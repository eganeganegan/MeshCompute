use super::*;
use crossterm::event::{Event, EventStream, KeyCode, KeyModifiers};
use ratatui::{
    layout::{Constraint, Layout},
    style::{Color, Style},
    widgets::{Block, Borders, Paragraph, Row, Table, TableState, Wrap},
};
use tokio_stream::StreamExt;

pub(super) async fn run(client: Client, limit: u32, interval: u64) -> Result<()> {
    use std::io::IsTerminal;
    ensure!(
        std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
        "tui requires an interactive terminal"
    );
    let initial = client
        .fetch(MonitorRequest {
            topic: "status".into(),
            limit,
            ..Default::default()
        })
        .await?;
    let (samples, mut latest) = tokio::sync::watch::channel(initial);
    let (queries, mut query) = tokio::sync::watch::channel(MonitorRequest {
        topic: "status".into(),
        limit,
        ..Default::default()
    });
    let poller = client.clone();
    let sampler = tokio::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_millis(interval));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {_=timer.tick()=>{},r=query.changed()=>{if r.is_err(){break;}}}
            let request = query.borrow().clone();
            let v = poller
                .fetch(request)
                .await
                .unwrap_or_else(|e| json!({"available":false,"error":e.to_string()}));
            if samples.send(v).is_err() {
                break;
            }
        }
    });
    // Register before entering raw mode or drawing the first frame.
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut terminal = ratatui::try_init()?;
    struct Restore(tokio::task::JoinHandle<()>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ratatui::restore();
            self.0.abort();
        }
    }
    let _restore = Restore(sampler);
    let mut input = EventStream::new();
    let mut tab = 0usize;
    let mut selection = 0usize;
    let mut scroll = 0u16;
    let mut detail = String::new();
    let mut status = "Connected".to_owned();
    let (messages, mut message) = tokio::sync::mpsc::channel::<String>(1);
    let mut busy = false;
    loop {
        let value = latest.borrow_and_update().clone();
        terminal.draw(|f| draw(f, &value, tab, selection, scroll, &detail, &status))?;
        tokio::select! {
            _=terminate.recv()=>break,
            _=interrupt.recv()=>break,
            r=latest.changed()=>{if r.is_err(){break;}},
            Some(result)=message.recv()=>{detail=result;busy=false;},
            event=input.next()=>{
                let key=match event {
                    Some(Ok(Event::Key(key)))=>key,
                    Some(Ok(_))=>continue,
                    Some(Err(error))=>return Err(error.into()),
                    None=>break,
                };
                if key.kind!=crossterm::event::KeyEventKind::Press{continue;}
                match key.code {
                    KeyCode::Char('q')|KeyCode::Esc=>break,
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL)=>break,
                    KeyCode::Tab=>{tab=(tab+1)%4;selection=0;scroll=0;detail.clear();},
                    KeyCode::Down=>selection=selection.saturating_add(1),
                    KeyCode::Up=>selection=selection.saturating_sub(1),
                    KeyCode::PageDown=>scroll=scroll.saturating_add(10),
                    KeyCode::PageUp=>scroll=scroll.saturating_sub(10),
                    KeyCode::Char('0')=>{queries.send(MonitorRequest{topic:"status".into(),limit,..Default::default()})?;selection=0;status="Live first window".into();},
                    KeyCode::Char('n')=>{
                        let mut request=queries.borrow().clone();
                        if tab==0 {request.worker_id=value["workers"].as_array().and_then(|w|w.last()).and_then(|w|w["id"].as_str()).unwrap_or_default().into();}
                        else {request.before_job_id=value["jobs"].as_array().and_then(|j|j.last()).and_then(|j|j["id"].as_u64()).unwrap_or(0);}
                        queries.send(request)?;selection=0;status="Paged view; 0 returns to first window".into();
                    }
                    KeyCode::Enter|KeyCode::Char('l'|'e'|'d'|'r') if !busy=>{
                        let action=key.code;let c=client.clone();let tx=messages.clone();
                        let worker=value["workers"].as_array().and_then(|w|w.get(selection)).cloned();
                        let job=value["jobs"].as_array().and_then(|j|j.get(selection)).and_then(|j|j["id"].as_u64());
                        if tab==0&&worker.is_none()||tab==1&&job.is_none(){continue;}
                        busy=true;status="Request in progress; q exits".into();
                        tokio::spawn(async move {
                            let result=if tab==0 {
                                let w=worker.unwrap_or(Value::Null);
                                match action {
                                    KeyCode::Char('d')=>c.mode(w["id"].as_str().unwrap_or_default().into(),WorkerMode::Draining).await,
                                    KeyCode::Char('r')=>c.mode(w["id"].as_str().unwrap_or_default().into(),WorkerMode::Enabled).await,
                                    _=>Ok(w)
                                }
                            }else if let Some(id)=job {
                                if action==KeyCode::Char('l'){c.logs(id).await}else{c.fetch(MonitorRequest{topic:if action==KeyCode::Char('e'){"explain"}else{"trace"}.into(),job_id:id,limit:200,..Default::default()}).await}
                            }else{Ok(Value::Null)};
                            let text=result.and_then(|v|Ok(serde_json::to_string_pretty(&v)?)).unwrap_or_else(|e|e.to_string());let _=tx.send(text).await;
                        });
                    }
                    _=>{}
                }
            }
        }
        let len = if tab == 0 {
            value["workers"].as_array().map_or(0, Vec::len)
        } else {
            value["jobs"].as_array().map_or(0, Vec::len)
        };
        selection = selection.min(len.saturating_sub(1));
    }
    Ok(())
}
fn clean(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_control() && c != '\n' && c != '\t' {
                '�'
            } else {
                c
            }
        })
        .collect()
}
fn draw(
    f: &mut ratatui::Frame<'_>,
    v: &Value,
    tab: usize,
    selection: usize,
    scroll: u16,
    detail: &str,
    status: &str,
) {
    let area = Layout::vertical([
        Constraint::Length(3),
        Constraint::Min(5),
        Constraint::Length(3),
    ])
    .split(f.area());
    let title = format!(
        "MESHCOMPUTE | {} | workers {}/{} | {}\n[Tab] workers / jobs / events / metrics  [n] next page [0] first",
        ["Workers", "Jobs", "Events", "Metrics"][tab],
        v["online_workers"],
        v["total_workers"],
        if v["available"] == false {
            "CONTROLLER UNAVAILABLE"
        } else {
            "LIVE"
        }
    );
    f.render_widget(
        Paragraph::new(title).style(Style::default().fg(Color::Cyan)),
        area[0],
    );
    if !detail.is_empty() {
        f.render_widget(
            Paragraph::new(clean(detail))
                .wrap(Wrap { trim: false })
                .scroll((scroll, 0))
                .block(
                    Block::default()
                        .borders(Borders::ALL)
                        .title("Inspection [Tab] closes; PgUp/PgDn scroll"),
                ),
            area[1],
        );
    } else if tab == 0 || tab == 1 {
        let records = v[if tab == 0 { "workers" } else { "jobs" }]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let rows = records.into_iter().map(|x| {
            if tab == 0 {
                let cpu = if x["telemetry_stale"] == false && x["online"] == true {
                    x["telemetry"]["cpu_utilization_percent"]["value"]
                        .as_f64()
                        .map(|n| format!("{n:.1}"))
                        .unwrap_or_else(|| "unavailable".into())
                } else {
                    "unavailable".into()
                };
                Row::new(vec![
                    clean(x["name"].as_str().unwrap_or("")),
                    x["id"].as_str().unwrap_or("").chars().take(12).collect(),
                    format!(
                        "{}/{}",
                        x["os"].as_str().unwrap_or("unavailable"),
                        x["arch"].as_str().unwrap_or("unavailable")
                    ),
                    format!(
                        "{}/{}",
                        x["health"].as_str().unwrap_or("unavailable"),
                        x["mode"].as_str().unwrap_or("unavailable")
                    ),
                    cpu,
                    x["active_attempts"].to_string(),
                ])
            } else {
                Row::new(vec![
                    x["id"].to_string(),
                    x["state"].as_str().unwrap_or("").into(),
                    x["attempt"].to_string(),
                    x["worker_id"]
                        .as_str()
                        .unwrap_or("")
                        .chars()
                        .take(12)
                        .collect(),
                    x["result"]["duration_ms"]
                        .as_u64()
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "unavailable".into()),
                    clean(&x["argv"].to_string()),
                ])
            }
        });
        let headers = if tab == 0 {
            vec![
                "Name",
                "Worker ID",
                "Platform",
                "Health/mode",
                "CPU %",
                "Active",
            ]
        } else {
            vec![
                "Job",
                "State",
                "Attempt",
                "Worker",
                "Duration ms",
                "Command",
            ]
        };
        let table = Table::new(
            rows,
            [
                Constraint::Length(18),
                Constraint::Length(14),
                Constraint::Length(20),
                Constraint::Length(24),
                Constraint::Length(14),
                Constraint::Min(12),
            ],
        )
        .header(Row::new(headers).style(Style::default().fg(Color::Cyan)))
        .row_highlight_style(Style::default().bg(Color::DarkGray));
        let mut state = TableState::default().with_selected(Some(selection));
        f.render_stateful_widget(table, area[1], &mut state);
    } else {
        let text = if tab == 2 {
            serde_json::to_string_pretty(&v["events"]).unwrap_or_default()
        } else {
            metrics(v)
        };
        f.render_widget(
            Paragraph::new(clean(&text))
                .scroll((scroll, 0))
                .wrap(Wrap { trim: false }),
            area[1],
        );
    }
    let footer = if v["available"] == false {
        v["error"].as_str().unwrap_or("unavailable")
    } else {
        status
    };
    f.render_widget(
        Paragraph::new(format!(
            "{}\n[Enter] inspect [l] logs [e] explain [d] drain [r] restore [q] quit",
            clean(footer)
        )),
        area[2],
    );
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn renders_small_terminal_and_missing_metrics() {
        let backend = ratatui::backend::TestBackend::new(60, 15);
        let mut terminal = ratatui::Terminal::new(backend).unwrap();
        terminal
            .draw(|f| {
                draw(
                    f,
                    &json!({"workers":[],"jobs":[],"available":false,"error":"disconnected"}),
                    0,
                    0,
                    0,
                    "",
                    "test",
                )
            })
            .unwrap();
        assert!(format!("{:?}", terminal.backend().buffer()).contains("MESHCOMPUTE"));
        assert!(!clean("\u{1b}[31m").contains('\u{1b}'));
    }
}
