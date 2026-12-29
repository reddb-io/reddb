use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

#[derive(Debug)]
pub enum SqliteError {
    Io(io::Error),
    InvalidFormat,
    InvalidPageType(u8),
    TableNotFound(String),
    UnsupportedFeature(String),
}

impl From<io::Error> for SqliteError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

pub struct SqliteReader {
    file: File,
    page_size: u32,
}

#[derive(Debug, Clone)]
pub struct SqliteValue {
    pub data: Vec<u8>,
    pub data_type: SqliteType,
}

impl SqliteValue {
    pub fn as_string(&self) -> Option<String> {
        String::from_utf8(self.data.clone()).ok()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqliteType {
    Null,
    Integer,
    Float,
    Text,
    Blob,
}

impl SqliteReader {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, SqliteError> {
        let mut file = File::open(path)?;

        let mut header = [0u8; 100];
        if file.read(&mut header)? != 100 {
            return Err(SqliteError::InvalidFormat);
        }

        if &header[0..16] != b"SQLite format 3\0" {
            return Err(SqliteError::InvalidFormat);
        }

        let page_size_be = u16::from_be_bytes([header[16], header[17]]);
        let page_size = if page_size_be == 1 {
            65536
        } else {
            page_size_be as u32
        };

        Ok(Self { file, page_size })
    }

    fn read_page(&mut self, page_id: u32) -> Result<Vec<u8>, SqliteError> {
        let offset = (page_id as u64 - 1) * self.page_size as u64;
        self.file.seek(SeekFrom::Start(offset))?;

        let mut buf = vec![0u8; self.page_size as usize];
        self.file.read_exact(&mut buf)?;
        Ok(buf)
    }

    fn read_varint(data: &[u8], pos: &mut usize) -> u64 {
        let mut result = 0u64;
        for _i in 0..8 {
            if *pos >= data.len() {
                return result;
            }
            let byte = data[*pos];
            *pos += 1;
            result = (result << 7) | ((byte & 0x7F) as u64);
            if (byte & 0x80) == 0 {
                return result;
            }
        }
        if *pos < data.len() {
            let byte = data[*pos];
            *pos += 1;
            result = (result << 8) | (byte as u64);
        }
        result
    }

    fn parse_record(data: &[u8]) -> Result<Vec<SqliteValue>, SqliteError> {
        let mut pos = 0;
        let _header_len = Self::read_varint(data, &mut pos);

        let header_start = 0;
        pos = 0;
        let header_len = Self::read_varint(data, &mut pos) as usize;
        let header_end = header_start + header_len;

        let mut serial_types = Vec::new();
        while pos < header_end {
            serial_types.push(Self::read_varint(data, &mut pos));
        }

        let mut values = Vec::new();

        for type_code in serial_types {
            let (len, type_enum) = match type_code {
                0 => (0, SqliteType::Null),
                1 => (1, SqliteType::Integer),
                2 => (2, SqliteType::Integer),
                3 => (3, SqliteType::Integer),
                4 => (4, SqliteType::Integer),
                5 => (6, SqliteType::Integer),
                6 => (8, SqliteType::Integer),
                7 => (8, SqliteType::Float),
                8 => (0, SqliteType::Integer),
                9 => (0, SqliteType::Integer),
                n if n >= 12 && n % 2 == 0 => (((n - 12) / 2) as usize, SqliteType::Blob),
                n if n >= 13 && n % 2 == 1 => (((n - 13) / 2) as usize, SqliteType::Text),
                _ => (0, SqliteType::Null),
            };

            let val_data = if len > 0 {
                if pos + len > data.len() {
                    return Err(SqliteError::InvalidFormat);
                }
                let d = data[pos..pos + len].to_vec();
                pos += len;
                d
            } else {
                Vec::new()
            };

            values.push(SqliteValue {
                data: val_data,
                data_type: type_enum,
            });
        }

        Ok(values)
    }

    pub fn scan_table(&mut self, root_page: u32) -> Result<Vec<Vec<SqliteValue>>, SqliteError> {
        let mut records = Vec::new();
        let mut queue = vec![root_page];

        while let Some(page_id) = queue.pop() {
            let raw_page = self.read_page(page_id)?;
            let page = &raw_page;

            let header_offset = if page_id == 1 { 100 } else { 0 };

            if page.len() < header_offset + 8 {
                continue;
            }

            let page_type = page[header_offset];
            let cell_count =
                u16::from_be_bytes([page[header_offset + 3], page[header_offset + 4]]) as usize;

            let cell_arr_start = header_offset + 8;

            match page_type {
                0x0D => {
                    for i in 0..cell_count {
                        let ptr_offset = cell_arr_start + (i * 2);
                        let cell_ptr =
                            u16::from_be_bytes([page[ptr_offset], page[ptr_offset + 1]]) as usize;
                        if cell_ptr >= page.len() {
                            continue;
                        }

                        let mut pos = cell_ptr;
                        let _payload_len = Self::read_varint(page, &mut pos);
                        let _row_id = Self::read_varint(page, &mut pos);

                        if pos < page.len() {
                            if let Ok(record) = Self::parse_record(&page[pos..]) {
                                records.push(record);
                            }
                        }
                    }
                }
                0x05 => {
                    for i in 0..cell_count {
                        let ptr_offset = cell_arr_start + (i * 2);
                        let cell_ptr =
                            u16::from_be_bytes([page[ptr_offset], page[ptr_offset + 1]]) as usize;

                        let pos = cell_ptr;
                        let left_child = u32::from_be_bytes([
                            page[pos],
                            page[pos + 1],
                            page[pos + 2],
                            page[pos + 3],
                        ]);
                        queue.push(left_child);
                    }
                    let right_child = u32::from_be_bytes([
                        page[header_offset + 8],
                        page[header_offset + 9],
                        page[header_offset + 10],
                        page[header_offset + 11],
                    ]);
                    queue.push(right_child);
                }
                _ => {}
            }
        }

        Ok(records)
    }

    pub fn find_table_root(&mut self, name: &str) -> Result<u32, SqliteError> {
        let rows = self.scan_table(1)?;

        for row in rows {
            if row.len() >= 4 {
                if let Some(type_str) = row[0].as_string() {
                    if type_str == "table" {
                        if let Some(tbl_name) = row[1].as_string() {
                            if tbl_name == name {
                                if let SqliteType::Integer = row[3].data_type {
                                    return Ok(Self::parse_int(&row[3].data) as u32);
                                }
                            }
                        }
                    }
                }
            }
        }

        Err(SqliteError::TableNotFound(name.to_string()))
    }

    fn parse_int(data: &[u8]) -> i64 {
        let mut val = 0i64;
        for &b in data {
            val = (val << 8) | (b as i64);
        }
        val
    }
}
