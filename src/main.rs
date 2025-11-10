use std::process::Stdio;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::signal::unix::SignalKind;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut sigint = tokio::signal::unix::signal(SignalKind::interrupt())?;

    let lines = 3;
    let mut command = Command::new("sh");
    command.args(&[
        "-c",
        &format!(
            "for i in $(seq 1 {}); do echo \"Line $i\"; sleep 1; done",
            lines
        ),
    ]);

    let (kill_tx, kill_rx) = tokio::sync::oneshot::channel::<()>();
    let (tx, rx) = tokio::sync::mpsc::channel(10);
    let rx_stream = ReceiverStream::new(rx);
    let mut filtered_stream = rx_stream.filter(|line: &String| line.contains("Line 2"));
    let command_handle = run_command(command, kill_rx, tx);
    tokio::pin!(command_handle);

    loop {
        tokio::select! {
            _ = sigint.recv() => {
                println!("Received SIGINT, terminating.");
                kill_tx.send(()).expect("Failed to send kill signal");
                // NOTE: now there is no way to close the rx channel from here, since it was moved
                // to rx_stream
                // rx.close();
                println!("Kill signal sent to command.");
                println!("Waiting for async task to complete.");
                command_handle.await;
                break;
            }
            line = filtered_stream.next() => {
                match line {
                    Some(line) => {
                        println!("Received: {line}");
                    }
                    None => {
                        println!("All output received.");
                        break;
                    }
                }
            }
            _ = &mut command_handle => {
                println!("Command execution completed.");
            }
        }
    }

    while let Some(_) = filtered_stream.next().await {} // Drain remaining lines

    println!("Async task completed.");

    Ok(())
}

async fn run_command(
    mut command: Command,
    mut kill_rx: tokio::sync::oneshot::Receiver<()>,
    sender: tokio::sync::mpsc::Sender<String>,
) {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // NOTE: set process group so SIGINT is not sent to child processes and does not kill them
        // immediately.
        .process_group(0);

    let mut child = command.spawn().expect("Failed to spawn command");
    let stdout = child.stdout.take().expect("Failed to get stdout");

    let reader = BufReader::new(stdout);
    let mut lines = reader.lines();

    loop {
        println!("Waiting for next line or kill signal...");
        tokio::select! {
            line = lines.next_line() => {
                match line {
                    Ok(Some(content)) => {
                        if sender.send(content).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) => break, // EOF reached
                    Err(e) => {
                        eprintln!("Error reading line: {}", e);
                        break;
                    }
                }
            }
            _ = &mut kill_rx => {
                println!("Kill signal received, terminating command.");
                child.kill().await.expect("Failed to kill command");
                break;
            }
        }
    }

    println!("Exiting run_command function.");
}
