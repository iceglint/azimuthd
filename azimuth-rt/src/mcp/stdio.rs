//! Drive ordinary harness pipes on the same reactor as the RPC tasks.
//! Reopen rather than dup: O_NONBLOCK on a dup changes the original file
//! description too. Non-pipes and inaccessible procfs retain blocking I/O
//! on independent threads, never the reactor or its shutdown path.
use serde_json::Value;
use std::io::{self, BufRead, Write};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::unix::pipe::OpenOptions,
    sync::{mpsc, oneshot},
};

pub fn reader() -> mpsc::Receiver<Vec<u8>> {
    let (send, input) = mpsc::channel(32);
    if let Ok(pipe) = OpenOptions::new().open_receiver("/proc/self/fd/0") {
        tokio::spawn(async move {
            let mut lines = BufReader::new(pipe).split(b'\n');
            while let Ok(Some(line)) = lines.next_segment().await {
                if send.send(line).await.is_err() {
                    break;
                }
            }
        });
    } else {
        std::thread::spawn(move || {
            for line in io::stdin().lock().split(b'\n') {
                let Ok(line) = line else { break };
                if send.blocking_send(line).is_err() {
                    break;
                }
            }
        });
    }
    input
}

fn frame(msg: &Value) -> Vec<u8> {
    let mut data = msg.to_string().into_bytes();
    data.push(b'\n');
    data
}

pub fn writer(listed: Arc<AtomicBool>) -> (mpsc::Sender<Value>, oneshot::Receiver<io::Result<()>>) {
    // Only tools/list returns result.tools. Publishing after the complete
    // write (not dispatch) keeps a blocked or failed frame from attesting.
    let flushed = move |msg: &Value| {
        if msg["result"]["tools"]
            .as_array()
            .is_some_and(|tools| !tools.is_empty())
        {
            listed.store(true, Ordering::Release);
        }
    };
    let (output, mut responses) = mpsc::channel(32);
    let (closed, done) = oneshot::channel();
    if let Ok(mut pipe) = OpenOptions::new().open_sender("/proc/self/fd/1") {
        tokio::spawn(async move {
            // Unbuffered pipe; write_all completes one full frame at a time.
            while let Some(msg) = responses.recv().await {
                if let Err(error) = pipe.write_all(&frame(&msg)).await {
                    let _ = closed.send(Err(error));
                    return;
                }
                flushed(&msg);
            }
            let _ = closed.send(Ok(()));
        });
    } else {
        std::thread::spawn(move || {
            let mut out = io::stdout().lock();
            while let Some(msg) = responses.blocking_recv() {
                if let Err(error) = out.write_all(&frame(&msg)).and_then(|_| out.flush()) {
                    let _ = closed.send(Err(error));
                    return;
                }
                flushed(&msg);
            }
            let _ = closed.send(Ok(()));
        });
    }
    (output, done)
}
