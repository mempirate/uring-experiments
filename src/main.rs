use std::time::Instant;

const N: usize = 1000000;
const MSG_SIZE: usize = 8192;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    echo_uring();
    // echo_tokio();

    Ok(())
}

fn echo_uring() {
    use tokio_uring::{
        buf::BoundedBuf as _,
        net::{TcpListener, TcpStream},
    };

    let mut rt = tokio_uring::builder();
    rt.uring_builder(&tokio_uring::uring_builder().setup_sqpoll(200).setup_sqpoll_cpu(3).setup_single_issuer());
    rt.entries(1024);

    rt.start(async {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = listener.local_addr().unwrap();

        tracing::info!("Listening on {}", addr);

        // Accept a single connection.
        tokio_uring::spawn(async move {
            let (stream, src) = listener.accept().await.unwrap();
            tracing::info!("Accepted connection from {}", src);

            let mut n = 0;

            let mut buf = vec![0u8; MSG_SIZE];
            loop {
                let (result, nbuf) = stream.read(buf).await;
                buf = nbuf;

                let read = result.unwrap();
                if read == 0 {
                    tracing::debug!("{} closed, {} total echoed", src, n);
                    break;
                }

                let (res, slice) = stream.write(buf.slice(..read)).submit().await;
                res.unwrap();
                buf = slice.into_inner();
                tracing::debug!("{} all {} bytes echoed", src, read);
                n += read;
            }
        });

        let client = TcpStream::connect(addr).await.unwrap();
        tracing::info!("Connected to {}", addr);

        let mut buf = vec![0u8; MSG_SIZE];
        let mut msg = vec![1u8; MSG_SIZE];

        let start = Instant::now();
        for _ in 0..N {
            // NOTE: With io_uring, we need to pass ownership of the buffer to the kernel.
            // The buffer is returned back after the operation completes, so we can reuse it.
            let (res, nmsg) = client.write(msg).submit().await;
            res.unwrap();
            msg = nmsg;
            let (res, nbuf) = client.read(buf).await;
            buf = nbuf;
            res.unwrap();
            tracing::debug!("Received: {}", String::from_utf8_lossy(&buf));
        }
        let duration = start.elapsed();
        tracing::info!("io_uring");
        tracing::info!(
            "Time taken to echo {} messages: {:?}, {}/s, throughput: {}/s",
            N,
            duration,
            N as f64 / duration.as_secs_f64(),
            (N as f64 * MSG_SIZE as f64) / duration.as_secs_f64()
        );
    });
}

fn echo_tokio() {
    use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}};

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();

    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tracing::info!("Listening on {}", addr);

        tokio::spawn(async move {
            let (mut stream, src) = listener.accept().await.unwrap();
            tracing::info!("Accepted connection from {}", src);

            let mut n = 0;

            let mut buf = vec![0u8; MSG_SIZE];
            loop {
                let read = stream.read(&mut buf).await.unwrap();
                if read == 0 {
                    tracing::warn!("{} closed, {} total echoed", src, n);
                    break;
                }

                stream.write_all(&buf[..read]).await.unwrap();
                tracing::debug!("{} all {} bytes echoed", src, read);
                n += read;
            }
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        tracing::info!("Connected to {}", addr);

        let mut buf = vec![0u8; MSG_SIZE];
        let msg = vec![1u8; MSG_SIZE];

        let start = Instant::now();
        for _ in 0..N {
            client.write_all(&msg).await.unwrap();
            let read = client.read(&mut buf).await.unwrap();
            tracing::debug!("Received: {}", String::from_utf8_lossy(&buf[..read]));
        }

        let duration = start.elapsed();
        tracing::info!("Tokio epoll");
        tracing::info!(
            "Time taken to echo {} messages: {:?}, {}/s, throughput: {}/s",
            N,
            duration,
            N as f64 / duration.as_secs_f64(),
            (N as f64 * MSG_SIZE as f64) / duration.as_secs_f64()
        );
    });
}
