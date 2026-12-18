//! Converts the Python messages of some types, such as `IMU` and `Image`, to the Rust types of
//! `mosaico-ontology`, to write them.

use std::str::FromStr;

use mosaico_ontology::{
    Bytes, CompressedImage, Header, Image, ImageFormat, Imu, Quaternion, Time, Vector3d,
};
use pyo3::buffer::PyBuffer;
use pyo3::conversion::FromPyObjectOwned;
use pyo3::exceptions::PyException;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyDict, PyFloat, PyList, PyString};

use crate::errors::invalid;
use crate::values::model_dict;

struct Fields<'a, 'py> {
    object: &'a Bound<'py, PyAny>,
    dict: Option<Bound<'py, PyDict>>,
}

impl<'a, 'py> Fields<'a, 'py> {
    fn of(object: &'a Bound<'py, PyAny>) -> Self {
        Self {
            object,
            dict: model_dict(object),
        }
    }

    fn py(&self) -> Python<'py> {
        self.object.py()
    }

    fn get(&self, name: &Bound<'py, PyString>) -> PyResult<Bound<'py, PyAny>> {
        if let Some(dict) = &self.dict
            && let Some(value) = dict.get_item(name)?
        {
            return Ok(value);
        }
        self.object.getattr(name)
    }

    fn optional(&self, name: &Bound<'py, PyString>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let value = self.get(name)?;
        Ok((!value.is_none()).then_some(value))
    }

    fn field<T: FromPyObjectOwned<'py>>(&self, name: &Bound<'py, PyString>) -> PyResult<T> {
        self.get(name)
            .and_then(|value| value.extract::<T>().map_err(Into::into))
            .map_err(|e| at(name, e))
    }

    fn nested<T>(
        &self,
        name: &Bound<'py, PyString>,
        convert: impl FnOnce(&Bound<'py, PyAny>) -> PyResult<T>,
    ) -> PyResult<Option<T>> {
        self.optional(name)
            .and_then(|value| value.map(|v| convert(&v)).transpose())
            .map_err(|e| at(name, e))
    }

    fn required<T>(
        &self,
        name: &Bound<'py, PyString>,
        convert: impl FnOnce(&Bound<'py, PyAny>) -> PyResult<T>,
    ) -> PyResult<T> {
        self.nested(name, convert)?
            .ok_or_else(|| invalid(format!("field '{name}' is required")))
    }
}

fn at(name: &Bound<'_, PyString>, error: PyErr) -> PyErr {
    let py = name.py();
    if !error.is_instance_of::<PyException>(py) {
        return error;
    }
    let message = error
        .value(py)
        .str()
        .map_or_else(|_| error.to_string(), |text| text.to_string());
    match message.strip_prefix("field '") {
        Some(rest) => invalid(format!("field '{name}.{rest}")),
        None => invalid(format!("field '{name}': {message}")),
    }
}

fn time(object: &Bound<'_, PyAny>) -> PyResult<Time> {
    let fields = Fields::of(object);
    let py = fields.py();
    Ok(Time {
        seconds: fields.field(intern!(py, "seconds"))?,
        nanoseconds: fields.field(intern!(py, "nanoseconds"))?,
    })
}

fn header(fields: &Fields<'_, '_>) -> PyResult<Option<Header>> {
    let py = fields.py();
    fields.nested(intern!(py, "header"), |header| {
        let header = Fields::of(header);
        Ok(Header {
            timestamp: header.nested(intern!(py, "timestamp"), time)?,
            frame_id: header.field(intern!(py, "frame_id"))?,
            sample_counter: header.field(intern!(py, "sample_counter"))?,
        })
    })
}

fn covariance(fields: &Fields<'_, '_>) -> PyResult<(Option<Vec<f64>>, Option<i16>)> {
    let py = fields.py();
    let name = intern!(py, "covariance");
    let covariance = fields
        .get(name)
        .and_then(|value| floats(&value))
        .map_err(|e| at(name, e))?;
    Ok((covariance, fields.field(intern!(py, "covariance_type"))?))
}

fn floats(value: &Bound<'_, PyAny>) -> PyResult<Option<Vec<f64>>> {
    if let Ok(list) = value.cast_exact::<PyList>() {
        let mut out = Vec::with_capacity(list.len());
        for item in list.iter() {
            let Ok(item) = item.cast_exact::<PyFloat>() else {
                return value.extract();
            };
            out.push(item.value());
        }
        return Ok(Some(out));
    }
    value.extract()
}

fn vector3d(object: &Bound<'_, PyAny>) -> PyResult<Vector3d> {
    let fields = Fields::of(object);
    let py = fields.py();
    let (covariance, covariance_type) = covariance(&fields)?;
    Ok(Vector3d {
        x: fields.field(intern!(py, "x"))?,
        y: fields.field(intern!(py, "y"))?,
        z: fields.field(intern!(py, "z"))?,
        covariance,
        covariance_type,
        header: header(&fields)?,
    })
}

fn quaternion(object: &Bound<'_, PyAny>) -> PyResult<Quaternion> {
    let fields = Fields::of(object);
    let py = fields.py();
    let (covariance, covariance_type) = covariance(&fields)?;
    Ok(Quaternion {
        x: fields.field(intern!(py, "x"))?,
        y: fields.field(intern!(py, "y"))?,
        z: fields.field(intern!(py, "z"))?,
        w: fields.field(intern!(py, "w"))?,
        covariance,
        covariance_type,
        header: header(&fields)?,
    })
}

pub(crate) fn imu(object: &Bound<'_, PyAny>) -> PyResult<Imu> {
    let fields = Fields::of(object);
    let py = fields.py();
    Ok(Imu {
        header: header(&fields)?,
        acceleration: fields.required(intern!(py, "acceleration"), vector3d)?,
        angular_velocity: fields.required(intern!(py, "angular_velocity"), vector3d)?,
        orientation: fields.nested(intern!(py, "orientation"), quaternion)?,
    })
}

fn bytes(fields: &Fields<'_, '_>) -> PyResult<Bytes> {
    let py = fields.py();
    let data = fields.get(intern!(py, "data"))?;
    if let Ok(bytes) = data.cast::<PyBytes>() {
        return Ok(Bytes::from_owner(PyBackedBytes::from(bytes.clone())));
    }
    match PyBuffer::<u8>::get(&data) {
        Ok(buffer) => buffer.to_vec(py).map(Bytes::from),
        Err(_) => Err(invalid(format!(
            "field 'data' must be bytes, not {}",
            data.get_type().name()?
        ))),
    }
}

fn format(fields: &Fields<'_, '_>) -> PyResult<ImageFormat> {
    let py = fields.py();
    let name = intern!(py, "format");
    let format: String = fields.field(name)?;
    ImageFormat::from_str(&format).map_err(|e| at(name, invalid(e.to_string())))
}

pub(crate) fn image(object: &Bound<'_, PyAny>) -> PyResult<Image> {
    let fields = Fields::of(object);
    let py = fields.py();
    Ok(Image {
        header: header(&fields)?,
        data: bytes(&fields)?,
        format: format(&fields)?,
        width: fields.field(intern!(py, "width"))?,
        height: fields.field(intern!(py, "height"))?,
        stride: fields.field(intern!(py, "stride"))?,
        encoding: fields.field(intern!(py, "encoding"))?,
        is_bigendian: fields.field(intern!(py, "is_bigendian"))?,
    })
}

pub(crate) fn compressed_image(object: &Bound<'_, PyAny>) -> PyResult<CompressedImage> {
    let fields = Fields::of(object);
    Ok(CompressedImage {
        header: header(&fields)?,
        data: bytes(&fields)?,
        format: format(&fields)?,
    })
}
