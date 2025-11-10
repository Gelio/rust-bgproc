# Rust bgproc

An example of using background processes in Rust with [tokio](https://tokio.rs/).

This shows how to:

- start a command in the background
- capture its output and read it line-by-line
- filter output using [`tokio_stream`](https://docs.rs/tokio-stream/latest/tokio_stream/)
- handle termination signals (`SIGINT`) to clean up background processes gracefully

This is by no means perfect. I am not a Rust pro. I just got this working and decided to share it.

## How to run

```sh
cargo run
```
