//! One downstream SSE response can span several independent HTTP messages.
use super::{Chunk, Driver, Route, full, is_sse, send};
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{
    Request,
    body::{Frame, Incoming},
    http::request::Parts,
};
use std::{mem, rc::Rc, time::Duration};
use tokio::{sync::mpsc, time};

pub(super) async fn relay(
    tx: mpsc::Sender<Chunk>,
    route: Rc<Route>,
    head: Parts,
    replay: Bytes,
    mut body: Incoming,
    mut driver: Driver,
) {
    let retired = route.retired();
    tokio::pin!(retired);
    loop {
        // Only the uncommitted event belongs to this particular backend.
        let mut events = Events::default();
        loop {
            let frame = tokio::select! {
                _ = &mut retired => return,
                frame = body.frame() => frame,
            };
            let Some(Ok(frame)) = frame else { break };
            if let Ok(data) = frame.into_data()
                && let Some(bytes) = events.feed(&data)
                && tx.send(Ok(Frame::data(bytes))).await.is_err()
            {
                return;
            }
        }
        drop(events);
        drop(driver);
        let next = reconnect(&route, &head, &replay);
        tokio::pin!(next);
        loop {
            let heartbeat = Bytes::from_static(b": upstream-reloading\n\n");
            if tx.send(Ok(Frame::data(heartbeat))).await.is_err() {
                return;
            }
            tokio::select! {
                _ = &mut retired => return,
                result = &mut next => {
                    let Some(pair) = result else { return };
                    (body, driver) = pair;
                    break;
                }
                _ = time::sleep(Duration::from_millis(250)) => {}
            }
        }
    }
}

async fn reconnect(route: &Rc<Route>, head: &Parts, replay: &Bytes) -> Option<(Incoming, Driver)> {
    let mut delay = Duration::from_millis(25);
    loop {
        route.recover();
        // Rejoin the admission queue on each attempt: holding its FIFO lock
        // indefinitely here would also disable 504s for unrelated requests.
        time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(1));
        let Ok((stream, _active)) = route.connect().await else {
            continue;
        };
        let request = Request::from_parts(head.clone(), full(replay.clone()));
        if let Ok((response, driver)) = send(stream, request).await {
            // A real refusal (including 204) ends the subscription. A
            // transport failure before headers is not a refusal.
            return is_sse(&response).then(|| (response.into_body(), driver));
        }
    }
}

// WHATWG SSE dispatches on an empty line, not a DATA frame or an HTTP
// chunk. Forward the complete prefix immediately and forget the tail at EOF:
// a following heartbeat must never complete a torn event.
#[derive(Default)]
struct Events {
    pending: Vec<u8>,
    in_line: bool,
    after_cr: bool,
}

impl Events {
    fn feed(&mut self, data: &[u8]) -> Option<Bytes> {
        let start = self.pending.len();
        let mut end = 0;
        for (i, &byte) in data.iter().enumerate() {
            if byte == b'\n' && self.after_cr {
                // Include the LF of a CRLF even across reads.
                if end == start + i {
                    end += 1;
                }
            } else if matches!(byte, b'\r' | b'\n') {
                if !self.in_line {
                    end = start + i + 1;
                }
                self.in_line = false;
            } else {
                self.in_line = true;
            }
            self.after_cr = byte == b'\r';
        }
        self.pending.extend_from_slice(data);
        if end == 0 {
            return None;
        }
        let tail = self.pending.split_off(end);
        Some(mem::replace(&mut self.pending, tail).into())
    }
}
