use std::process::Stdio;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let lines = 3;
    let mut command = Command::new("sh");
    command.args(&[
        "-c",
        &format!(
            "for i in $(seq 1 {}); do echo \"Line $i\"; sleep 1; done",
            lines
        ),
    ]);

    let (tx, rx) = tokio::sync::mpsc::channel(10);
    let handle = tokio::spawn(async move {
        let mut receiver = rx;
        while let Some(line) = receiver.recv().await {
            println!("Received: {}", line);
        }
    });
    run_command(command, tx).await;
    println!("Command execution completed.");
    handle.await?;
    println!("Async task completed.");

    Ok(())
}

async fn run_command(mut command: Command, sender: tokio::sync::mpsc::Sender<String>) {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let child = command.spawn().expect("Failed to spawn command");
    let stdout = child.stdout.expect("Failed to get stdout");

    let reader = BufReader::new(stdout);
    let mut lines = reader.lines();

    loop {
        let line = lines.next_line().await;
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
}
