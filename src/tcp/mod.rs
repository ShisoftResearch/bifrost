use bifrost_hasher::hash_str;
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

pub mod client;
pub mod server;
pub mod shortcut;

pub static STANDALONE_ADDRESS: &'static str = "STANDALONE";

lazy_static! {
    pub static ref STANDALONE_ADDRESS_STRING: String = String::from(STANDALONE_ADDRESS);
    pub static ref STANDALONE_SERVER_ID: u64 = hash_str(&STANDALONE_ADDRESS_STRING);
}

#[cfg(test)]
lazy_static! {
    /// Serializes every test that touches the standalone identity.
    ///
    /// `STANDALONE_ADDRESS` is one process-global pseudo-address with one
    /// shortcut registration and one client-pool entry, so tests using it are not
    /// independent — they operate on the same object. Two distinct failures came
    /// out of that, measured 2026-08-17:
    ///
    /// - `rpc`'s pool tests install one-shot hooks and then wait on channels. Run
    ///   concurrently, each could consume the other's hook and block on a sender
    ///   that had already been dropped, which **hung the whole suite** rather than
    ///   failing it (79 minutes before the process was killed).
    /// - `tcp::client`'s `test_client_standalone_address` asserts that connecting
    ///   to STANDALONE *fails*, which is only true while no standalone server has
    ///   a shortcut registered. Any concurrent standalone server makes the connect
    ///   succeed through the shortcut and the assertion false.
    ///
    /// It lives here rather than in `rpc` because the thing it guards is the
    /// standalone identity, which is a `tcp` concept, and both modules need it.
    ///
    /// A `tokio` mutex rather than a `std` one: guards are held across awaits, and
    /// a panicking test releases by unwinding instead of poisoning the lock for
    /// every test after it.
    pub(crate) static ref STANDALONE_TEST_LOCK: tokio::sync::Mutex<()> =
        tokio::sync::Mutex::new(());
}

// Consecutive small frames can otherwise wait for the peer's delayed ACK.
fn framed_socket(socket: TcpStream) -> std::io::Result<Framed<TcpStream, LengthDelimitedCodec>> {
    socket.set_nodelay(true)?;
    Ok(Framed::new(socket, LengthDelimitedCodec::new()))
}

/// Frame an already admitted, dedicated connection. The limit excludes the
/// four-byte length prefix. The caller owns shutdown, progress and backpressure.
pub fn bounded_socket(
    socket: TcpStream,
    max_payload: usize,
) -> std::io::Result<Framed<TcpStream, LengthDelimitedCodec>> {
    let mut framed = framed_socket(socket)?;
    if max_payload == 0 || max_payload > framed.codec().max_frame_length() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "payload limit must be positive and within the TCP codec limit",
        ));
    }
    framed.codec_mut().set_max_frame_length(max_payload);
    Ok(framed)
}

#[tokio::test]
async fn bounded_socket_checks_both_directions_before_the_body() {
    use bytes::Bytes;
    use futures::{SinkExt, StreamExt};
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut raw = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = bounded_socket(stream, 4).unwrap();
    assert!(peer.get_ref().nodelay().unwrap());
    raw.write_all(b"\0\0\0\x04test\0\0\0\x05").await.unwrap();
    assert_eq!(&peer.next().await.unwrap().unwrap()[..], b"test");
    assert!(peer.next().await.unwrap().is_err());
    assert!(peer.send(Bytes::from_static(b"large")).await.is_err());
    assert!(bounded_socket(raw, usize::MAX).is_err());
}

#[tokio::test]
async fn framed_socket_enables_nodelay_on_both_ends() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    for socket in [client, server] {
        socket.set_nodelay(false).unwrap();
        let framed = framed_socket(socket).unwrap();
        assert!(framed.get_ref().nodelay().unwrap());
    }
}
