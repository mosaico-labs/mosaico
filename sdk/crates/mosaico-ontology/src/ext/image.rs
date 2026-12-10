use bytes::Bytes;
use mosaico_core::{Error, Result};

use crate::{Image, ImageFormat};

impl Image {
    pub fn from_linear_pixels(
        pixels: crate::Pixels<'_>,
        width: i32,
        encoding: impl Into<String>,
        is_bigendian: Option<bool>,
        format: ImageFormat,
    ) -> Result<Self> {
        let size = |name: &str, value: u32| {
            i32::try_from(value).map_err(|_| {
                Error::invalid_argument(format!("{name} must be at most {}, not {value}", i32::MAX))
            })
        };
        let height = size("height", pixels.height)?;
        let stride = size("stride", pixels.stride)?;
        let empty = pixels.data.is_empty() && (height == 0 || stride == 0);
        let (data, format) = match format {
            ImageFormat::Png if empty => (Bytes::new(), ImageFormat::Raw),
            ImageFormat::Png => (Bytes::from(crate::encode_png(pixels)?), format),
            ImageFormat::Raw => (Bytes::copy_from_slice(pixels.data), format),
            other => {
                return Err(Error::invalid_argument(format!(
                    "invalid image format '{other}': supported formats are 'png' and 'raw'"
                )));
            }
        };
        Ok(Self {
            header: None,
            data,
            format,
            width,
            height,
            stride,
            encoding: encoding.into(),
            is_bigendian,
        })
    }

    pub fn to_linear_pixels(&self) -> Result<Bytes> {
        match self.format {
            ImageFormat::Raw => Ok(self.data.clone()),
            ImageFormat::Png => crate::decode_png(&self.data).map(Bytes::from),
            other => Err(Error::invalid_argument(format!(
                "cannot decode a '{other}' image: only 'png' and 'raw' are supported"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use mosaico_core::ErrorKind;

    use super::*;

    #[test]
    fn linear_pixels_round_trip() {
        let data = [1u8, 2, 3, 4, 5, 6];
        let pixels = crate::Pixels {
            data: &data,
            height: 2,
            stride: 3,
        };
        let image = Image::from_linear_pixels(pixels, 3, "mono8", None, ImageFormat::Png).unwrap();
        assert_eq!(
            (image.format, image.height, image.stride),
            (ImageFormat::Png, 2, 3)
        );
        assert_eq!(&image.to_linear_pixels().unwrap()[..], data);
        let raw = Image::from_linear_pixels(pixels, 3, "mono8", None, ImageFormat::Raw).unwrap();
        assert_eq!(&raw.data[..], data);
        let empty = crate::Pixels {
            data: &[],
            height: 0,
            stride: 3,
        };
        let empty = Image::from_linear_pixels(empty, 3, "mono8", None, ImageFormat::Png).unwrap();
        assert_eq!(empty.format, ImageFormat::Raw);
        let tall = crate::Pixels {
            data: &[],
            height: u32::MAX,
            stride: 0,
        };
        let error =
            Image::from_linear_pixels(tall, 0, "mono8", None, ImageFormat::Raw).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        let jpeg = Image::from_linear_pixels(pixels, 3, "mono8", None, ImageFormat::Jpeg);
        assert_eq!(jpeg.unwrap_err().kind(), ErrorKind::InvalidArgument);
    }
}
