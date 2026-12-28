//! GarminDevice.xml is the physical unit's own identity. Daily guided workouts
//! may disappear on sync and are never required for identifying a watch.
use super::{error, folder, listing, Device};
use crate::Result;
use xml::reader::{EventReader, XmlEvent};

#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
pub(super) fn check(device: &dyn Device, storage: u32, serial: &str) -> Result<()> {
    let mut list = listing(device, storage);
    let garmin = folder(&list(super::ROOT)?, "GARMIN")?;
    let file = list(garmin)?
        .into_iter()
        .find(|f| {
            !f.folder
                && f.name.eq_ignore_ascii_case("GarminDevice.xml")
                && (1..=4 * 1024 * 1024).contains(&f.size)
        })
        .ok_or_else(|| error("Cannot read the GarminDevice.xml unit identity"))?;
    let bytes = device.read(file.id, file.size as usize)?;
    if bytes.len() != file.size as usize {
        return Err(error("Incomplete GarminDevice.xml"));
    }
    verify(&bytes, serial)
}

fn verify(bytes: &[u8], serial: &str) -> Result<()> {
    let bad = || error("Missing or ambiguous GarminDevice.xml unit identity");
    let text = std::str::from_utf8(bytes).map_err(|_| bad())?;
    if text.contains("<!DOCTYPE") || text.contains('\0') {
        return Err(bad());
    }
    let mut fields = [None, None, None];
    let mut path = Vec::<String>::new();
    for event in EventReader::new(bytes) {
        match event.map_err(|_| bad())? {
            XmlEvent::StartElement { name, .. } => {
                path.push(name.local_name);
                if path.len() > 64 {
                    return Err(bad());
                }
            }
            XmlEvent::EndElement { .. } => {
                path.pop().ok_or_else(bad)?;
            }
            XmlEvent::Characters(value) => {
                let field = match path.as_slice() {
                    [device, id] if device == "Device" && id == "Id" => 0,
                    [device, model, key]
                        if device == "Device" && model == "Model" && key == "PartNumber" =>
                    {
                        1
                    }
                    [device, model, key]
                        if device == "Device" && model == "Model" && key == "SoftwareVersion" =>
                    {
                        2
                    }
                    _ => continue,
                };
                if fields[field].replace(value.trim().to_owned()).is_some() {
                    return Err(bad());
                }
            }
            _ => (),
        }
    }
    let id = fields[0]
        .as_ref()
        .and_then(|s| s.parse::<u32>().ok())
        .filter(|n| *n > 0)
        .ok_or_else(bad)?;
    if format!("{id:012x}") != serial {
        return Err(error("GarminDevice.xml does not match the USB serial"));
    }
    if fields[1].as_deref() != Some("006-B4024-00") || fields[2].as_deref() != Some("2952") {
        return Err(error("Unexpected GarminDevice.xml model or firmware. Qualification requires the 955 Solar on 29.52."));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unit_id_comes_from_root_and_cannot_conflict() {
        let src = r#"<Device xmlns="urn:garmin"><Model><PartNumber>006-B4024-00</PartNumber><SoftwareVersion>2952</SoftwareVersion></Model><Id>255</Id><Nested><Id>300</Id></Nested></Device>"#;
        let serial = "0000000000ff";
        verify(src.as_bytes(), serial).unwrap();
        assert!(verify(src.as_bytes(), "0000000000fe").is_err());
        for edited in [
            src.replace("<Id>255</Id>", ""),
            src.replace("255", "255</Id><Id>255"),
            src.replace("2952", "2953"),
            src.replace("4024", "4025"),
            format!("<!DOCTYPE Device>{src}"),
        ] {
            assert!(verify(edited.as_bytes(), serial).is_err());
        }
    }
}
