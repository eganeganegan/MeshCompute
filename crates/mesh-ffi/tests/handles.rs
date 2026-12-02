use meshffi::engine::{self, Reply};
use serde_json::{Value, json};
use std::{
    net::TcpListener,
    time::{Duration, Instant},
};
fn start(owner: u64, v: Value, data: Vec<u8>) -> u64 {
    engine::start(owner, &serde_json::to_vec(&v).unwrap(), data).unwrap()
}
fn wait(id: u64) -> Result<Reply, engine::Error> {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(r) = engine::poll(id, 10)? {
            return Ok(r);
        }
        assert!(Instant::now() < end, "request never completed");
    }
}
fn call(owner: u64, v: Value, data: Vec<u8>) -> Result<Reply, engine::Error> {
    let id = start(owner, v, data);
    let result = wait(id);
    engine::release(id).unwrap();
    result
}
fn groups() -> [u64; 2] {
    let sockets: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let manifest = json!({"version":1,"id":"binding-tests","epoch":sockets[2].local_addr().unwrap().to_string(),"control_address":sockets[2].local_addr().unwrap(),"members":(0..2).map(|r|json!({"worker_id":format!("worker-{r}"),"session":"session","domain":"local","architecture":std::env::consts::ARCH,"data_address":sockets[r].local_addr().unwrap()})).collect::<Vec<_>>()});
    drop(sockets);
    let ids:Vec<_>=(0..2).map(|rank|start(0,json!({"api_version":1,"op":"group_join","config":{"manifest":manifest,"rank":rank,"token":"a".repeat(64),"capacity":{"weight":1.0,"memory_bytes":67108864,"basis":"explicit test capacity"},"timeout_ms":5000}}),vec![])).collect();
    let values = ids
        .iter()
        .map(|id| wait(*id).unwrap().metadata["handle"].as_u64().unwrap())
        .collect::<Vec<_>>();
    for id in ids {
        engine::release(id).unwrap();
    }
    [values[0], values[1]]
}
fn both(groups: [u64; 2], v: Value) -> [Reply; 2] {
    let ids = groups.map(|g| start(g, v.clone(), vec![]));
    let replies = ids.map(|id| wait(id).unwrap());
    for id in ids {
        engine::release(id).unwrap();
    }
    replies
}
#[test]
fn version_payload_repeated_poll_and_released_handles() {
    let id = start(0, json!({"api_version":1,"op":"echo"}), vec![9; 65536]);
    let a = wait(id).unwrap();
    let b = wait(id).unwrap();
    assert_eq!(a.data, b.data);
    assert_eq!(a.data, vec![9; 65536]);
    engine::release(id).unwrap();
    assert_eq!(engine::poll(id, 0).err().unwrap().code, 3);
    assert_eq!(
        engine::start(0, b"{\"api_version\":2,\"op\":\"version\"}", vec![])
            .unwrap_err()
            .code,
        9
    );
    assert!(engine::start(0, b"\x80\x04pickle", vec![]).is_err());
    assert!(
        call(
            0,
            json!({"api_version":1,"op":"version","surprise":1}),
            vec![]
        )
        .is_err()
    );
}
#[test]
fn point_to_point_and_numerical_arrays_use_real_shared_groups() {
    let g = groups();
    let recv = start(
        g[1],
        json!({"api_version":1,"op":"receive","source":0,"tag":12}),
        vec![],
    );
    let send = start(
        g[0],
        json!({"api_version":1,"op":"send","destination":1,"tag":12,"layout":{"dtype":"i32","shape":[2]}}),
        [3i32.to_le_bytes(), 7i32.to_le_bytes()].concat(),
    );
    wait(send).unwrap();
    assert_eq!(
        wait(recv).unwrap().data,
        [3i32.to_le_bytes(), 7i32.to_le_bytes()].concat()
    );
    engine::release(send).unwrap();
    engine::release(recv).unwrap();
    let a = both(
        g,
        json!({"api_version":1,"op":"array_full","shape":[3,4],"precision":"f64","value":2.0}),
    )
    .map(|r| r.metadata["handle"].as_u64().unwrap());
    let t = both(a, json!({"api_version":1,"op":"array_transpose"}))
        .map(|r| r.metadata["handle"].as_u64().unwrap());
    let gathered = both(t, json!({"api_version":1,"op":"array_gather"}));
    for r in gathered {
        assert_eq!(r.metadata["shape"], json!([4, 3]));
        assert!(
            r.data
                .as_chunks::<8>()
                .0
                .iter()
                .all(|v| f64::from_le_bytes(*v) == 2.0)
        );
    }
    let sum = both(
        a,
        json!({"api_version":1,"op":"array_reduce","reduction":"sum"}),
    );
    assert!(sum.iter().all(|r| r.metadata["value"] == 24.0));
    for id in a.into_iter().chain(t) {
        engine::release(id).unwrap();
    }
    both(g, json!({"api_version":1,"op":"group_close"}));
    for id in g {
        engine::release(id).unwrap();
    }
}
#[test]
fn cancellation_and_malformed_collective_abort_peers() {
    for cancel in [false, true] {
        let g = groups();
        let receive = start(
            g[1],
            json!({"api_version":1,"op":"receive","source":0,"tag":99}),
            vec![],
        );
        if cancel {
            engine::cancel(receive).unwrap();
            assert_eq!(wait(receive).unwrap_err().code, 7);
        } else {
            let bad = start(
                g[0],
                json!({"api_version":1,"op":"not_an_operation"}),
                vec![],
            );
            assert!(wait(bad).is_err());
            engine::release(bad).unwrap();
            assert!(wait(receive).is_err());
        }
        engine::release(receive).unwrap();
        for id in g {
            engine::release(id).unwrap();
        }
    }
}

#[test]
fn portable_json_integer_bounds_and_independent_handle_ownership() {
    for bytes in [b"-9223372036854775808".as_slice(), b"9223372036854775807"] {
        assert_eq!(
            call(0, json!({"api_version":1,"op":"json_data"}), bytes.to_vec())
                .unwrap()
                .data,
            bytes
        );
    }
    for bytes in [
        b"-9223372036854775809".as_slice(),
        b"9223372036854775808",
        b"1e999",
        b"NaN",
    ] {
        assert!(call(0, json!({"api_version":1,"op":"json_data"}), bytes.to_vec()).is_err());
    }
    let original = start(0, json!({"api_version":1,"op":"echo"}), vec![1]);
    let retained = engine::retain(original).unwrap();
    assert_eq!(original >> 32, retained >> 32);
    engine::release(original).unwrap();
    assert_eq!(wait(retained).unwrap().data, vec![1]);
    engine::release(retained).unwrap();
}

#[test]
fn accelerator_residency_is_explicit_or_reports_unsupported() {
    let sockets: Vec<_> = (0..2)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let manifest = json!({"version":1,"id":"binding-staging","epoch":"staging-epoch","control_address":sockets[0].local_addr().unwrap(),"members":[{"worker_id":"only","session":"session","domain":"local","architecture":std::env::consts::ARCH,"data_address":sockets[1].local_addr().unwrap()}]});
    drop(sockets);
    let joined = call(
        0,
        json!({"api_version":1,"op":"group_join","config":{"manifest":manifest,"rank":0,"token":"b".repeat(64),"memory":"metal","capacity":{"weight":1.0,"memory_bytes":67108864,"basis":"explicit staging test"},"timeout_ms":5000}}),
        vec![],
    );
    #[cfg(not(all(feature = "metal", target_os = "macos")))]
    assert_eq!(joined.unwrap_err().code, 9);
    #[cfg(all(feature = "metal", target_os = "macos"))]
    {
        let g = joined
            .expect("Metal feature staging test requires a physical Metal device")
            .metadata["handle"]
            .as_u64()
            .unwrap();
        let a = call(
            g,
            json!({"api_version":1,"op":"array_full","shape":[4],"precision":"f64","value":3.0}),
            vec![],
        )
        .unwrap()
        .metadata["handle"]
            .as_u64()
            .unwrap();
        let data = call(a, json!({"api_version":1,"op":"array_gather"}), vec![])
            .unwrap()
            .data;
        assert_eq!(data, [3f64.to_le_bytes(); 4].concat());
        engine::release(a).unwrap();
        call(g, json!({"api_version":1,"op":"group_close"}), vec![]).unwrap();
        engine::release(g).unwrap();
    }
}
