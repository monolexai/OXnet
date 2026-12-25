use image::DynamicImage;

fn read16(bytes: &[u8], pos: usize, le: bool) -> u16 {
    let a = *bytes.get(pos).unwrap_or(&0) as u16;
    let b = *bytes.get(pos + 1).unwrap_or(&0) as u16;
    if le {
        a | (b << 8)
    } else {
        (a << 8) | b
    }
}

fn read32(bytes: &[u8], pos: usize, le: bool) -> u32 {
    let a = *bytes.get(pos).unwrap_or(&0) as u32;
    let b = *bytes.get(pos + 1).unwrap_or(&0) as u32;
    let c = *bytes.get(pos + 2).unwrap_or(&0) as u32;
    let d = *bytes.get(pos + 3).unwrap_or(&0) as u32;
    if le {
        a | (b << 8) | (c << 16) | (d << 24)
    } else {
        (a << 24) | (b << 16) | (c << 8) | d
    }
}

fn has_exif_header(bytes: &[u8], offset: usize) -> bool {
    bytes.get(offset) == Some(&0x45)
        && bytes.get(offset + 1) == Some(&0x78)
        && bytes.get(offset + 2) == Some(&0x69)
        && bytes.get(offset + 3) == Some(&0x66)
        && bytes.get(offset + 4) == Some(&0x00)
        && bytes.get(offset + 5) == Some(&0x00)
}

fn read_orientation_from_tiff(bytes: &[u8], tiff_start: usize) -> u16 {
    if tiff_start + 8 > bytes.len() {
        return 1;
    }
    let byte_order = (bytes[tiff_start] as u16) << 8 | bytes[tiff_start + 1] as u16;
    let le = byte_order == 0x4949;
    let ifd_offset = read32(bytes, tiff_start + 4, le) as usize;
    let ifd_start = tiff_start + ifd_offset;
    if ifd_start + 2 > bytes.len() {
        return 1;
    }
    let entry_count = read16(bytes, ifd_start, le) as usize;
    for i in 0..entry_count {
        let entry_pos = ifd_start + 2 + i * 12;
        if entry_pos + 12 > bytes.len() {
            return 1;
        }
        if read16(bytes, entry_pos, le) == 0x0112 {
            let value = read16(bytes, entry_pos + 8, le);
            return if (1..=8).contains(&value) { value } else { 1 };
        }
    }
    1
}

fn find_jpeg_tiff_offset(bytes: &[u8]) -> isize {
    let mut offset = 2usize;
    while offset + 1 < bytes.len() {
        if bytes[offset] != 0xff {
            return -1;
        }
        let marker = bytes[offset + 1];
        if marker == 0xff {
            offset += 1;
            continue;
        }
        if marker == 0xe1 {
            if offset + 4 >= bytes.len() {
                return -1;
            }
            let segment_start = offset + 4;
            if segment_start + 6 > bytes.len() {
                return -1;
            }
            if !has_exif_header(bytes, segment_start) {
                return -1;
            }
            return (segment_start + 6) as isize;
        }
        if offset + 4 > bytes.len() {
            return -1;
        }
        let length = ((bytes[offset + 2] as usize) << 8) | bytes[offset + 3] as usize;
        offset += 2 + length;
    }
    -1
}

fn find_webp_tiff_offset(bytes: &[u8]) -> isize {
    let mut offset = 12usize;
    while offset + 8 <= bytes.len() {
        let chunk_id = bytes[offset..offset + 4].to_vec();
        let chunk_size = bytes[offset + 4] as usize
            | ((bytes[offset + 5] as usize) << 8)
            | ((bytes[offset + 6] as usize) << 16)
            | ((bytes[offset + 7] as usize) << 24);
        let data_start = offset + 8;
        if chunk_id == b"EXIF" {
            if data_start + chunk_size > bytes.len() {
                return -1;
            }
            let tiff_start = if chunk_size >= 6 && has_exif_header(bytes, data_start) {
                data_start + 6
            } else {
                data_start
            };
            return tiff_start as isize;
        }
        offset = data_start + chunk_size + (chunk_size % 2);
    }
    -1
}

pub fn get_exif_orientation(bytes: &[u8]) -> u16 {
    let tiff = if bytes.len() >= 2 && bytes[0] == 0xff && bytes[1] == 0xd8 {
        find_jpeg_tiff_offset(bytes)
    } else if bytes.len() >= 12
        && bytes[0] == b'R'
        && bytes[1] == b'I'
        && bytes[2] == b'F'
        && bytes[3] == b'F'
        && bytes[8] == b'W'
        && bytes[9] == b'E'
        && bytes[10] == b'B'
        && bytes[11] == b'P'
    {
        find_webp_tiff_offset(bytes)
    } else {
        -1
    };
    if tiff < 0 {
        1
    } else {
        read_orientation_from_tiff(bytes, tiff as usize)
    }
}

pub fn apply_exif_orientation(image: DynamicImage, original_bytes: &[u8]) -> DynamicImage {
    match get_exif_orientation(original_bytes) {
        2 => image.fliph(),
        3 => image.fliph().flipv(),
        4 => image.flipv(),
        5 => image.rotate90().fliph(),
        6 => image.rotate90(),
        7 => image.rotate270().fliph(),
        8 => image.rotate270(),
        _ => image,
    }
}

