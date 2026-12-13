use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

#[derive(Debug)]
pub struct DecodeError(pub &'static str);

#[inline]
pub fn write_varu32(buf: &mut Vec<u8>, mut value: u32) {
    while value >= 0x80 {
        buf.push((value as u8) | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

#[inline]
pub fn write_varu64(buf: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buf.push((value as u8) | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

#[inline]
pub fn write_vari32(buf: &mut Vec<u8>, value: i32) {
    let zigzag = ((value << 1) ^ (value >> 31)) as u32;
    write_varu32(buf, zigzag);
}

#[inline]
pub fn write_vari64(buf: &mut Vec<u8>, value: i64) {
    let zigzag = ((value << 1) ^ (value >> 63)) as u64;
    write_varu64(buf, zigzag);
}

#[inline]
pub fn read_varu32(bytes: &[u8], pos: &mut usize) -> Result<u32, DecodeError> {
    let mut result = 0u32;
    let mut shift = 0u32;
    while *pos < bytes.len() {
        let byte = bytes[*pos];
        *pos += 1;
        result |= ((byte & 0x7F) as u32) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
        if shift >= 35 {
            return Err(DecodeError("varu32 overflow"));
        }
    }
    Err(DecodeError("unexpected eof (varu32)"))
}

#[inline]
pub fn read_varu64(bytes: &[u8], pos: &mut usize) -> Result<u64, DecodeError> {
    let mut result = 0u64;
    let mut shift = 0u32;
    while *pos < bytes.len() {
        let byte = bytes[*pos];
        *pos += 1;
        result |= ((byte & 0x7F) as u64) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
        if shift >= 70 {
            return Err(DecodeError("varu64 overflow"));
        }
    }
    Err(DecodeError("unexpected eof (varu64)"))
}

#[inline]
pub fn read_vari32(bytes: &[u8], pos: &mut usize) -> Result<i32, DecodeError> {
    let raw = read_varu32(bytes, pos)?;
    Ok(((raw >> 1) as i32) ^ (-((raw & 1) as i32)))
}

#[inline]
pub fn read_vari64(bytes: &[u8], pos: &mut usize) -> Result<i64, DecodeError> {
    let raw = read_varu64(bytes, pos)?;
    Ok(((raw >> 1) as i64) ^ (-((raw & 1) as i64)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IpKey {
    pub bytes: [u8; 16],
    pub len: u8,
}

impl IpKey {
    pub fn from(addr: &IpAddr) -> Self {
        match addr {
            IpAddr::V4(v4) => {
                let mut bytes = [0u8; 16];
                bytes[..4].copy_from_slice(&v4.octets());
                Self { bytes, len: 4 }
            }
            IpAddr::V6(v6) => {
                let mut bytes = [0u8; 16];
                bytes.copy_from_slice(&v6.octets());
                Self { bytes, len: 16 }
            }
        }
    }

    pub fn to_ip(self) -> IpAddr {
        if self.len == 4 {
            IpAddr::V4(Ipv4Addr::new(
                self.bytes[0],
                self.bytes[1],
                self.bytes[2],
                self.bytes[3],
            ))
        } else {
            IpAddr::V6(Ipv6Addr::from(self.bytes))
        }
    }
}

#[inline]
pub fn write_ip(buf: &mut Vec<u8>, addr: &IpAddr) {
    match addr {
        IpAddr::V4(v4) => {
            buf.push(0);
            buf.extend_from_slice(&v4.octets());
        }
        IpAddr::V6(v6) => {
            buf.push(1);
            buf.extend_from_slice(&v6.octets());
        }
    }
}

#[inline]
pub fn read_ip(bytes: &[u8], pos: &mut usize) -> Result<IpAddr, DecodeError> {
    if *pos >= bytes.len() {
        return Err(DecodeError("unexpected eof (ip tag)"));
    }
    let tag = bytes[*pos];
    *pos += 1;
    match tag {
        0 => {
            if *pos + 4 > bytes.len() {
                return Err(DecodeError("unexpected eof (ipv4)"));
            }
            let mut octets = [0u8; 4];
            octets.copy_from_slice(&bytes[*pos..*pos + 4]);
            *pos += 4;
            Ok(IpAddr::V4(Ipv4Addr::from(octets)))
        }
        1 => {
            if *pos + 16 > bytes.len() {
                return Err(DecodeError("unexpected eof (ipv6)"));
            }
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&bytes[*pos..*pos + 16]);
            *pos += 16;
            Ok(IpAddr::V6(Ipv6Addr::from(octets)))
        }
        _ => Err(DecodeError("invalid ip tag")),
    }
}

#[inline]
pub fn write_bytes(buf: &mut Vec<u8>, data: &[u8]) {
    write_varu32(buf, data.len() as u32);
    buf.extend_from_slice(data);
}

#[inline]
pub fn read_bytes<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a [u8], DecodeError> {
    let len = read_varu32(bytes, pos)? as usize;
    if *pos + len > bytes.len() {
        return Err(DecodeError("unexpected eof (bytes)"));
    }
    let slice = &bytes[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

#[inline]
pub fn write_string(buf: &mut Vec<u8>, value: &str) {
    write_bytes(buf, value.as_bytes());
}

#[inline]
pub fn read_string<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a str, DecodeError> {
    let data = read_bytes(bytes, pos)?;
    std::str::from_utf8(data).map_err(|_| DecodeError("invalid utf8"))
}

/// Write f64 as little-endian bytes
#[inline]
pub fn write_f64(buf: &mut Vec<u8>, value: f64) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// Read f64 from little-endian bytes
#[inline]
pub fn read_f64(bytes: &[u8], pos: &mut usize) -> Result<f64, DecodeError> {
    if *pos + 8 > bytes.len() {
        return Err(DecodeError("unexpected eof (f64)"));
    }
    let mut arr = [0u8; 8];
    arr.copy_from_slice(&bytes[*pos..*pos + 8]);
    *pos += 8;
    Ok(f64::from_le_bytes(arr))
}

/// Write f32 as little-endian bytes
#[inline]
pub fn write_f32(buf: &mut Vec<u8>, value: f32) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// Read f32 from little-endian bytes
#[inline]
pub fn read_f32(bytes: &[u8], pos: &mut usize) -> Result<f32, DecodeError> {
    if *pos + 4 > bytes.len() {
        return Err(DecodeError("unexpected eof (f32)"));
    }
    let mut arr = [0u8; 4];
    arr.copy_from_slice(&bytes[*pos..*pos + 4]);
    *pos += 4;
    Ok(f32::from_le_bytes(arr))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip<T: PartialEq + std::fmt::Debug>(
        val: T,
        write: impl Fn(&mut Vec<u8>, &T),
        read: impl Fn(&[u8], &mut usize) -> Result<T, DecodeError>,
    ) {
        let mut buf = Vec::new();
        write(&mut buf, &val);
        let mut pos = 0;
        assert_eq!(read(&buf, &mut pos).unwrap(), val);
        assert_eq!(pos, buf.len());
    }

    #[test]
    fn varint_roundtrip_and_errors() {
        for (val, expected) in [
            (0u32, &[0][..]),
            (1, &[1]),
            (127, &[127]),
            (128, &[0x80, 0x01]),
        ] {
            let mut buf = Vec::new();
            write_varu32(&mut buf, val);
            assert_eq!(buf, expected);
        }
        for val in [
            0u32,
            1,
            127,
            128,
            255,
            256,
            300,
            16383,
            16384,
            2097151,
            2097152,
            u32::MAX,
        ] {
            roundtrip(val, |b, v| write_varu32(b, *v), read_varu32);
        }
        for val in [0u64, 1, 127, 128, 255, 16384, u32::MAX as u64, u64::MAX] {
            roundtrip(val, |b, v| write_varu64(b, *v), read_varu64);
        }
        for val in [0i32, 1, -1, 127, -128, i32::MAX, i32::MIN] {
            roundtrip(val, |b, v| write_vari32(b, *v), read_vari32);
        }
        for val in [0i64, 1, -1, 127, -128, i64::MAX, i64::MIN] {
            roundtrip(val, |b, v| write_vari64(b, *v), read_vari64);
        }
        assert!(read_varu32(&[0x80], &mut 0).is_err());
        assert!(read_varu32(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x01], &mut 0).is_err());
    }

    #[test]
    fn ip_bytes_string_and_sequential_encoding() {
        let v4 = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1));
        let k4 = IpKey::from(&v4);
        assert_eq!(
            (k4.len, &k4.bytes[..4], k4.to_ip()),
            (4, &[192, 168, 1, 1][..], v4)
        );

        let v6 = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1));
        let k6 = IpKey::from(&v6);
        assert_eq!((k6.len, k6.to_ip()), (16, v6));

        let ip1 = IpKey::from(&IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let ip2 = IpKey::from(&IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        assert!(ip1 < ip2 && ip2 < k4);

        for (addr, len, tag) in [
            (IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 5, 0u8),
            (IpAddr::V6(Ipv6Addr::LOCALHOST), 17, 1),
        ] {
            let mut buf = Vec::new();
            write_ip(&mut buf, &addr);
            assert_eq!((buf.len(), buf[0]), (len, tag));
            assert_eq!(read_ip(&buf, &mut 0).unwrap(), addr);
        }
        for bad in [
            &[2u8, 0, 0, 0, 0][..],
            &[0, 192, 168],
            &[1, 0, 0, 0, 0, 0, 0, 0, 0],
        ] {
            assert!(read_ip(bad, &mut 0).is_err());
        }

        let large: Vec<u8> = (0..1000).map(|i| (i % 256) as u8).collect();
        for data in [&[][..], b"hello", large.as_slice()] {
            roundtrip(
                data.to_vec(),
                |b, v| write_bytes(b, v),
                |b, p| read_bytes(b, p).map(|s| s.to_vec()),
            );
        }
        roundtrip(
            "Hello, World! 🌍".to_string(),
            |b, v| write_string(b, v),
            |b, p| read_string(b, p).map(str::to_owned),
        );

        let mut bad_utf8 = Vec::new();
        write_varu32(&mut bad_utf8, 3);
        bad_utf8.extend_from_slice(&[0xFF, 0xFE, 0xFD]);
        assert!(read_string(&bad_utf8, &mut 0).is_err());

        let mut trunc = Vec::new();
        write_varu32(&mut trunc, 100);
        trunc.extend_from_slice(&[1, 2, 3]);
        assert!(read_bytes(&trunc, &mut 0).is_err());

        let mut seq = Vec::new();
        write_varu32(&mut seq, 42);
        write_ip(&mut seq, &IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        write_string(&mut seq, "test");
        write_vari32(&mut seq, -100);
        let mut pos = 0;
        assert_eq!(read_varu32(&seq, &mut pos).unwrap(), 42);
        assert_eq!(
            read_ip(&seq, &mut pos).unwrap(),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))
        );
        assert_eq!(read_string(&seq, &mut pos).unwrap(), "test");
        assert_eq!(read_vari32(&seq, &mut pos).unwrap(), -100);
        assert_eq!(pos, seq.len());
        assert_eq!(DecodeError("test error").0, "test error");
    }
}
