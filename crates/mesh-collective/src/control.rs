use crate::{
    group::Group,
    transport::{self, Failure, Security, Writer, closed, read_json, write_json},
};
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{Mutex, mpsc},
    time::timeout,
};

#[derive(Serialize, Deserialize)]
pub(crate) struct Hello {
    pub digest: String,
    pub token: String,
    pub rank: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Request {
    Begin { sequence: u64, descriptor: String },
    Finish { sequence: u64 },
    Close { sequence: u64 },
    Abort,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Response {
    Joined,
    Proceed,
    Closed,
    Abort(String),
}

pub(crate) async fn coordinator(
    listener: TcpListener,
    group: Group,
    token: String,
    security: Option<Security>,
    duration: Duration,
    failure: Failure,
) {
    let mut writers: Vec<Option<Writer>> = (0..group.members.len()).map(|_| None).collect();
    let (tx, mut events) = mpsc::channel(group.members.len() * 2);
    let result: Result<()> = async {
        let digest = group.digest()?;
        for _ in 0..group.members.len() {
            let mut stream = timeout(duration, transport::accept(&listener, &security)).await??;
            let hello: Hello = timeout(duration, read_json(&mut stream)).await??;
            ensure!(
                hello.digest == digest && transport::token_equal(&hello.token, &token),
                "group admission rejected"
            );
            ensure!(
                hello.rank < group.members.len() && writers[hello.rank].is_none(),
                "duplicate or invalid control rank"
            );
            let (mut reader, writer) = tokio::io::split(stream);
            writers[hello.rank] = Some(writer);
            let tx = tx.clone();
            let fail = failure.clone();
            tokio::spawn(async move {
                loop {
                    let result = tokio::select! { result=read_json::<Request>(&mut reader)=>result, _=fail.failed()=>break };
                    let terminal = result.is_err();
                    if tx.send((hello.rank, result)).await.is_err() || terminal {
                        break;
                    }
                }
            });
        }
        for writer in writers.iter_mut().flatten() {
            timeout(duration, write_json(writer, &Response::Joined)).await??;
        }
        let mut sequence = 0;
        let mut finishing = false;
        let mut expected = None;
        let mut seen = BTreeSet::new();
        loop {
            let (rank, request) = tokio::select! {
                event=events.recv()=>event.ok_or_else(closed)?,
                reason=failure.failed()=>bail!("{reason}"),
            };
            let request = request?;
            match &request {
                Request::Abort => bail!("rank {rank} aborted group"),
                Request::Begin { sequence: s, .. } => {
                    ensure!(!finishing && *s == sequence, "collective sequence mismatch")
                }
                Request::Finish { sequence: s } => ensure!(
                    finishing && *s == sequence,
                    "collective completion sequence mismatch"
                ),
                Request::Close { sequence: s } => ensure!(
                    !finishing && *s == sequence,
                    "group close sequence mismatch"
                ),
            }
            ensure!(seen.insert(rank), "duplicate collective arrival");
            if let Some(descriptor) = &expected {
                ensure!(*descriptor == request, "collective descriptors differ");
            } else {
                expected = Some(request);
            }
            if seen.len() == group.members.len() {
                let closing = matches!(expected, Some(Request::Close { .. }));
                for writer in writers.iter_mut().flatten() {
                    timeout(
                        duration,
                        write_json(
                            writer,
                            &if closing {
                                Response::Closed
                            } else {
                                Response::Proceed
                            },
                        ),
                    )
                    .await??;
                }
                if closing {
                    return Ok(());
                }
                seen.clear();
                expected = None;
                if finishing {
                    sequence += 1;
                }
                finishing = !finishing;
            }
        }
    }.await;
    let Err(error) = result else {
        return;
    };
    let reason = format!("control plane: {error}");
    failure.abort(reason.clone());
    for writer in writers.iter_mut().flatten() {
        let _ = timeout(
            Duration::from_secs(1),
            write_json(writer, &Response::Abort(reason.clone())),
        )
        .await;
    }
}

pub(crate) struct Control {
    writer: Arc<Mutex<Writer>>,
    responses: Mutex<mpsc::Receiver<Response>>,
}
impl Control {
    pub async fn connect(
        group: &Group,
        rank: usize,
        token: &str,
        security: &Option<Security>,
        failure: &Failure,
    ) -> Result<Self> {
        let mut stream = transport::connect(group.control_address, security).await?;
        write_json(
            &mut stream,
            &Hello {
                digest: group.digest()?,
                token: token.into(),
                rank,
            },
        )
        .await?;
        match read_json(&mut stream).await? {
            Response::Joined => {}
            Response::Abort(reason) => bail!("admission aborted: {reason}"),
            _ => return transport::unexpected(),
        }
        let (mut reader, writer) = tokio::io::split(stream);
        let writer = Arc::new(Mutex::new(writer));
        let (tx, rx) = mpsc::channel(2);
        let fail = failure.clone();
        tokio::spawn(async move {
            loop {
                let response = tokio::select! {result=read_json::<Response>(&mut reader)=>result, _=fail.failed()=>break};
                match response {
                    Ok(Response::Abort(reason)) => {
                        fail.abort(reason);
                        break;
                    }
                    Ok(value) => {
                        let closed = matches!(value, Response::Closed);
                        if tx.send(value).await.is_err() || closed {
                            break;
                        }
                    }
                    Err(error) => {
                        fail.abort(format!("control disconnect: {error}"));
                        break;
                    }
                }
            }
        });
        let writer_copy = writer.clone();
        let fail = failure.clone();
        tokio::spawn(async move {
            fail.failed().await;
            let _ = timeout(Duration::from_secs(1), async {
                let mut writer = writer_copy.lock().await;
                write_json(&mut *writer, &Request::Abort).await
            })
            .await;
        });
        Ok(Self {
            writer,
            responses: Mutex::new(rx),
        })
    }
    pub async fn exchange(&self, request: Request) -> Result<()> {
        write_json(&mut *self.writer.lock().await, &request).await?;
        match self
            .responses
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(closed)?
        {
            Response::Proceed | Response::Closed => Ok(()),
            _ => transport::unexpected(),
        }
    }
}
