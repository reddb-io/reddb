//! Async RedWire frame I/O over any Tokio byte stream.
//!
//! This module owns the read/write choreography around the canonical frame
//! codec. Transport setup, authentication policy, and dispatch remain outside
//! `reddb-wire`.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::{
    decode_frame_parts, decode_frame_parts_owned, encode_frame, frame_len_from_header, Frame,
    FrameError, FRAME_HEADER_SIZE,
};

#[derive(Debug)]
pub enum RedWireIoError {
    Io(io::Error),
    Frame(FrameError),
}

impl std::fmt::Display for RedWireIoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "{err}"),
            Self::Frame(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for RedWireIoError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Frame(err) => Some(err),
        }
    }
}

impl From<io::Error> for RedWireIoError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<FrameError> for RedWireIoError {
    fn from(err: FrameError) -> Self {
        Self::Frame(err)
    }
}

pub async fn read_frame_async<S>(stream: &mut S) -> Result<Frame, RedWireIoError>
where
    S: AsyncRead + Unpin + Send,
{
    let mut header = [0u8; FRAME_HEADER_SIZE];
    stream.read_exact(&mut header).await?;
    let length = frame_len_from_header(&header)?;

    let payload_len = length - FRAME_HEADER_SIZE;
    let mut payload = vec![0u8; payload_len];
    if length > FRAME_HEADER_SIZE {
        stream.read_exact(&mut payload).await?;
    }
    Ok(decode_frame_parts_owned(&header, payload)?)
}

pub async fn write_frame_async<S>(stream: &mut S, frame: &Frame) -> Result<(), RedWireIoError>
where
    S: AsyncWrite + Unpin + Send,
{
    stream.write_all(&encode_frame(frame)).await?;
    Ok(())
}

/// Encode one frame for transports that move already-chunked binary payloads,
/// such as RedWire-over-WebSocket.
pub fn frame_to_bytes(frame: &Frame) -> Vec<u8> {
    encode_frame(frame)
}

/// Drain the next complete RedWire frame from an accumulated byte buffer.
///
/// This gives chunked transports the same canonical frame parsing as
/// [`read_frame_async`] without making callers know the header size or codec
/// choreography.
pub fn drain_next_frame(buffer: &mut Vec<u8>) -> Result<Option<Frame>, FrameError> {
    if buffer.len() < FRAME_HEADER_SIZE {
        return Ok(None);
    }

    let mut header = [0u8; FRAME_HEADER_SIZE];
    header.copy_from_slice(&buffer[..FRAME_HEADER_SIZE]);
    let length = frame_len_from_header(&header)?;
    if buffer.len() < length {
        return Ok(None);
    }

    let payload = &buffer[FRAME_HEADER_SIZE..length];
    let frame = decode_frame_parts(&header, payload)?;
    buffer.drain(..length);
    Ok(Some(frame))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::redwire::MessageKind;

    #[tokio::test]
    async fn async_frame_io_round_trips_over_duplex() {
        let (mut left, mut right) = tokio::io::duplex(1024);
        let frame = Frame::new(MessageKind::Ping, 42, b"hello".to_vec());

        write_frame_async(&mut left, &frame).await.unwrap();
        let decoded = read_frame_async(&mut right).await.unwrap();

        assert_eq!(decoded, frame);
    }

    #[test]
    fn chunked_frame_io_drains_complete_frames_and_keeps_leftover() {
        let first = Frame::new(MessageKind::Ping, 1, b"one".to_vec());
        let second = Frame::new(MessageKind::Pong, 2, b"two".to_vec());
        let mut bytes = frame_to_bytes(&first);
        bytes.extend_from_slice(&frame_to_bytes(&second));
        bytes.extend_from_slice(b"partial");

        assert_eq!(drain_next_frame(&mut bytes).unwrap(), Some(first));
        assert_eq!(drain_next_frame(&mut bytes).unwrap(), Some(second));
        assert_eq!(drain_next_frame(&mut bytes).unwrap(), None);
        assert_eq!(bytes, b"partial");
    }

    #[test]
    fn chunked_frame_io_waits_for_complete_payload() {
        let frame = Frame::new(MessageKind::Ping, 1, b"hello".to_vec());
        let mut bytes = frame_to_bytes(&frame);
        bytes.pop();

        assert_eq!(drain_next_frame(&mut bytes).unwrap(), None);
    }
}
