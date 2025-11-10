use tokio::process::Command;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let lines = 3;
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "for i in $(seq 1 {lines}); do echo \"Line $i\"; sleep 1; done"
        ))
        .output();

    let output = output.await?;

    println!("Output: {}", String::from_utf8_lossy(&output.stdout));

    Ok(())
}
