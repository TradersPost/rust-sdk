//! What the generated models name `uuid::Uuid` and `chrono::DateTime<..>` (the template of the models imports these instead of the
//! crates): ids and times are strings, as the API writes them, so a user needs neither crate to build a request.

pub(crate) mod uuid {
    pub type Uuid = String;
}

pub(crate) mod chrono {
    /// `DateTime<FixedOffset>` is a string; the parameter is only there so the generated name resolves.
    pub type DateTime<Tz> = <Tz as Zone>::Time;
    pub type FixedOffset = ();

    pub trait Zone {
        type Time;
    }

    impl Zone for () {
        type Time = String;
    }
}

/// A member a request may clear: left out is `None`, a `null` that was read is `Some(None)`.
pub(crate) fn present<'de, T: serde::Deserialize<'de>, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Option<T>>, D::Error> {
    <Option<T> as serde::Deserialize>::deserialize(deserializer).map(Some)
}
