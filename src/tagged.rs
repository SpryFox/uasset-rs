//! Reader for tagged property serialization (the editor, non-cooked format).
//!
//! Two tag layouts, chosen by the package's UE5 object version:
//! - `PROPERTY_TAG_COMPLETE_TYPE_NAME` (UE 5.4) and later: `operator<<(FStructuredArchive::FSlot, FPropertyTag&)`
//!   in Engine/Source/Runtime/CoreUObject/Private/UObject/PropertyTag.cpp.
//! - Earlier: `LoadPropertyTagNoFullType` in the same file. The UE4-era version gates inside it
//!   (struct GUID, array inner type, set/map types, property GUID) are assumed present; every asset
//!   this tool targets is newer than all of them.
//!
//! Object roots also carry `UStruct::SerializeVersionedTaggedProperties`'s control byte (Class.cpp)
//! from `PROPERTY_TAG_EXTENSION_AND_OVERRIDABLE_SERIALIZATION` on.
//!
//! Values of a handful of types are decoded; every other value is skipped by its tag size, so an
//! unknown type never desyncs the stream.

use serde::Serialize;
use std::io::{Read, Seek, SeekFrom};
use uasset::ObjectExport;

/// `EPropertyTagFlags` in PropertyTag.cpp.
const TAG_HAS_ARRAY_INDEX: u8 = 0x01;
const TAG_HAS_PROPERTY_GUID: u8 = 0x02;
const TAG_HAS_PROPERTY_EXTENSIONS: u8 = 0x04;
const TAG_HAS_BINARY_OR_NATIVE_SERIALIZE: u8 = 0x08;
const TAG_BOOL_TRUE: u8 = 0x10;

/// `EPropertyTagExtension::OverridableInformation` and
/// `EClassSerializationControlExtension::OverridableSerializationInformation`.
const OVERRIDABLE_INFORMATION: u8 = 0x02;

/// Nesting limit for structs inside structs. Guards against corrupt data recursing without end.
const MAX_STRUCT_DEPTH: usize = 8;

/// Largest recorded tagged property range this reader will load.
const MAX_PROPERTY_BYTES: i64 = 64 * 1024 * 1024;

/// How much of an export to load when the package does not record where its tagged properties end.
const MAX_UNBOUNDED_PROPERTY_BYTES: i64 = 1024 * 1024;

/// One decoded property value.
#[derive(Debug, Serialize, Clone, PartialEq)]
#[serde(untagged)]
pub enum PropertyValue {
    Bool(bool),
    Int(i64),
    Float(f64),
    /// NameProperty, EnumProperty and enum-backed ByteProperty values, e.g. `EGridSurfaceType::Floor`.
    Name(String),
    /// Fixed-size native structs (IntVector, IntPoint, Vector, ...), components in declaration order.
    IntTuple(Vec<i64>),
    FloatTuple(Vec<f64>),
    /// ObjectProperty: the raw `FPackageIndex` (positive = export + 1, negative = -(import + 1), 0 = null).
    Object(ObjectIndex),
    /// Arrays of a decodable element type.
    Array(Vec<PropertyValue>),
    /// Tagged (non-native) struct: its own properties.
    Struct(Vec<Property>),
    /// A value this reader does not decode. The type is kept so the output shows what was skipped.
    Skipped { skipped_type: String },
}

#[derive(Debug, Serialize, Clone, Copy, PartialEq)]
pub struct ObjectIndex {
    pub package_index: i32,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct Property {
    pub name: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub array_index: i32,
    pub value: PropertyValue,
}

fn is_zero(value: &i32) -> bool {
    *value == 0
}

/// One node of an `FPropertyTypeName`. `inner_count` children follow it in pre-order.
struct TypeNode {
    name: String,
    inner_count: i32,
}

/// Which tag layout a package uses, from its UE5 object version.
#[derive(Clone, Copy, Debug)]
pub struct TagLayout {
    /// `PROPERTY_TAG_COMPLETE_TYPE_NAME`: full type name and a flags byte in every tag.
    pub complete_type_name: bool,
    /// `PROPERTY_TAG_EXTENSION_AND_OVERRIDABLE_SERIALIZATION`: the object root control byte, and an
    /// extensions byte in legacy-layout tags.
    pub extensions: bool,
    /// `SCRIPT_SERIALIZATION_OFFSET`: the export table records where the tagged properties start and
    /// end. Before it, a plain object's tagged properties start at the first byte of the export.
    pub script_offsets: bool,
}

/// A property tag, reduced to what decoding needs. Both layouts produce this.
struct TagHeader {
    name: String,
    type_nodes: Vec<TypeNode>,
    size: i32,
    array_index: i32,
    bool_true: bool,
    /// Whether a struct value is native (binary) rather than nested tags. Unknown for the legacy
    /// layout, which does not record it.
    binary_or_native: Option<bool>,
}

/// Reads the tagged properties of one export.
///
/// `names` is the package name table. The export must come from a package saved without
/// unversioned properties (any editor asset).
pub fn read_export_properties<R: Read + Seek>(
    reader: &mut R,
    names: &[String],
    export: &ObjectExport,
    layout: TagLayout,
) -> Result<Vec<Property>, String> {
    let (start, length) = if layout.script_offsets {
        if export.script_serialization_end_offset <= export.script_serialization_start_offset {
            return Err("export has no script serialization range".to_string());
        }
        (
            export.serial_offset + export.script_serialization_start_offset,
            export.script_serialization_end_offset - export.script_serialization_start_offset,
        )
    } else {
        // No recorded end: the tagged properties come first and the export's native data (for a mesh,
        // its geometry) follows, so read only a bounded prefix.
        (export.serial_offset, export.serial_size.min(MAX_UNBOUNDED_PROPERTY_BYTES))
    };
    if length < 0 || length > MAX_PROPERTY_BYTES {
        return Err(format!("tagged property range of {} bytes is out of bounds", length));
    }

    // One read for the whole range. Parsing then seeks within memory; seeking the file reader for
    // every property would throw away its buffer each time.
    let mut buffer = vec![0u8; length as usize];
    reader
        .seek(SeekFrom::Start(start as u64))
        .and_then(|_| reader.read_exact(&mut buffer))
        .map_err(|e| e.to_string())?;
    let mut memory = std::io::Cursor::new(buffer);

    let mut cursor = Cursor { reader: &mut memory, names, limit: length as u64, layout };

    // UObject root: one EClassSerializationControlExtension byte, then an operation byte if the
    // overridable-serialization bit is set.
    if layout.extensions {
        let control = cursor.read_u8()?;
        if control & OVERRIDABLE_INFORMATION != 0 {
            cursor.read_u8()?;
        }
    }

    cursor.read_tagged_properties(0)
}

struct Cursor<'a, R> {
    reader: &'a mut R,
    names: &'a [String],
    /// Absolute end of the export's script data; no read may pass it.
    limit: u64,
    layout: TagLayout,
}

impl<R: Read + Seek> Cursor<'_, R> {
    fn position(&mut self) -> Result<u64, String> {
        self.reader.stream_position().map_err(|e| e.to_string())
    }

    fn read_exact(&mut self, buffer: &mut [u8]) -> Result<(), String> {
        let position = self.position()?;
        if position + buffer.len() as u64 > self.limit {
            return Err(format!(
                "read of {} bytes at {} passes the end of the export at {}",
                buffer.len(),
                position,
                self.limit
            ));
        }
        self.reader.read_exact(buffer).map_err(|e| e.to_string())
    }

    fn read_u8(&mut self) -> Result<u8, String> {
        let mut buffer = [0u8; 1];
        self.read_exact(&mut buffer)?;
        Ok(buffer[0])
    }

    fn read_i16(&mut self) -> Result<i16, String> {
        let mut buffer = [0u8; 2];
        self.read_exact(&mut buffer)?;
        Ok(i16::from_le_bytes(buffer))
    }

    fn read_i32(&mut self) -> Result<i32, String> {
        let mut buffer = [0u8; 4];
        self.read_exact(&mut buffer)?;
        Ok(i32::from_le_bytes(buffer))
    }

    fn read_i64(&mut self) -> Result<i64, String> {
        let mut buffer = [0u8; 8];
        self.read_exact(&mut buffer)?;
        Ok(i64::from_le_bytes(buffer))
    }

    fn read_f32(&mut self) -> Result<f32, String> {
        let mut buffer = [0u8; 4];
        self.read_exact(&mut buffer)?;
        Ok(f32::from_le_bytes(buffer))
    }

    fn read_f64(&mut self) -> Result<f64, String> {
        let mut buffer = [0u8; 8];
        self.read_exact(&mut buffer)?;
        Ok(f64::from_le_bytes(buffer))
    }

    fn skip(&mut self, count: u64) -> Result<(), String> {
        let position = self.position()?;
        self.seek_to(position + count)
    }

    fn seek_to(&mut self, position: u64) -> Result<(), String> {
        if position > self.limit {
            return Err(format!("seek to {} passes the end of the export at {}", position, self.limit));
        }
        self.reader
            .seek(SeekFrom::Start(position))
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    /// An `FName` in export data: name table index, then number (0 = no suffix, N = `_{N-1}`).
    fn read_name(&mut self) -> Result<String, String> {
        let index = self.read_i32()?;
        let number = self.read_i32()?;
        let base = usize::try_from(index)
            .ok()
            .and_then(|i| self.names.get(i))
            .ok_or_else(|| format!("name index {} is outside the name table", index))?;
        if number > 0 {
            Ok(format!("{}_{}", base, number - 1))
        } else {
            Ok(base.clone())
        }
    }

    /// An `FPropertyTypeName`: nodes in pre-order, read until every declared child is consumed.
    fn read_type_name(&mut self) -> Result<Vec<TypeNode>, String> {
        let mut nodes = Vec::new();
        let mut remaining: i32 = 1;
        while remaining > 0 {
            let name = self.read_name()?;
            let inner_count = self.read_i32()?;
            if !(0..=64).contains(&inner_count) || nodes.len() > 256 {
                return Err(format!("implausible property type name (node {} has {} children)", name, inner_count));
            }
            remaining += inner_count - 1;
            nodes.push(TypeNode { name, inner_count });
        }
        Ok(nodes)
    }

    /// `EPropertyTagExtension` byte, then its payload: EOverriddenPropertyOperation (uint8) and
    /// bExperimentalOverridableLogic (bool, serialized as 4 bytes).
    fn skip_tag_extensions(&mut self) -> Result<(), String> {
        let extensions = self.read_u8()?;
        if extensions & OVERRIDABLE_INFORMATION != 0 {
            self.skip(1 + 4)?;
        }
        Ok(())
    }

    /// A tag in the `PROPERTY_TAG_COMPLETE_TYPE_NAME` layout, after its name.
    fn read_complete_tag(&mut self, name: String) -> Result<TagHeader, String> {
        let type_nodes = self.read_type_name()?;
        let size = self.read_i32()?;
        let flags = self.read_u8()?;
        let array_index = if flags & TAG_HAS_ARRAY_INDEX != 0 { self.read_i32()? } else { 0 };
        if flags & TAG_HAS_PROPERTY_GUID != 0 {
            self.skip(16)?;
        }
        if flags & TAG_HAS_PROPERTY_EXTENSIONS != 0 {
            self.skip_tag_extensions()?;
        }
        Ok(TagHeader {
            name,
            type_nodes,
            size,
            array_index,
            bool_true: flags & TAG_BOOL_TRUE != 0,
            binary_or_native: Some(flags & TAG_HAS_BINARY_OR_NATIVE_SERIALIZE != 0),
        })
    }

    /// A tag in the legacy layout, after its name. The type name is rebuilt from the per-type extras
    /// the way `LoadPropertyTagNoFullType` does, so decoding sees the same type nodes either way.
    fn read_legacy_tag(&mut self, name: String) -> Result<TagHeader, String> {
        let type_name = self.read_name()?;
        let size = self.read_i32()?;
        let array_index = self.read_i32()?;

        let leaf = |name: String| TypeNode { name, inner_count: 0 };
        let mut type_nodes = Vec::new();
        let mut bool_true = false;
        match type_name.as_str() {
            "StructProperty" => {
                let struct_name = self.read_name()?;
                self.skip(16)?; // StructGuid
                type_nodes.push(TypeNode { name: type_name, inner_count: 1 });
                type_nodes.push(leaf(struct_name));
            }
            "BoolProperty" => {
                bool_true = self.read_u8()? != 0;
                type_nodes.push(leaf(type_name));
            }
            "ByteProperty" | "EnumProperty" => {
                let enum_name = self.read_name()?;
                type_nodes.push(TypeNode { name: type_name, inner_count: 1 });
                type_nodes.push(leaf(enum_name));
            }
            "ArrayProperty" | "SetProperty" | "OptionalProperty" => {
                let inner_type = self.read_name()?;
                type_nodes.push(TypeNode { name: type_name, inner_count: 1 });
                type_nodes.push(leaf(inner_type));
            }
            "MapProperty" => {
                let key_type = self.read_name()?;
                let value_type = self.read_name()?;
                type_nodes.push(TypeNode { name: type_name, inner_count: 2 });
                type_nodes.push(leaf(key_type));
                type_nodes.push(leaf(value_type));
            }
            _ => type_nodes.push(leaf(type_name)),
        }

        if self.read_u8()? != 0 {
            self.skip(16)?; // PropertyGuid
        }
        if self.layout.extensions {
            self.skip_tag_extensions()?;
        }

        Ok(TagHeader { name, type_nodes, size, array_index, bool_true, binary_or_native: None })
    }

    fn read_tagged_properties(&mut self, depth: usize) -> Result<Vec<Property>, String> {
        if depth > MAX_STRUCT_DEPTH {
            return Err("struct nesting too deep".to_string());
        }

        let mut properties = Vec::new();
        loop {
            let name = self.read_name()?;
            if name == "None" {
                return Ok(properties);
            }

            let tag = if self.layout.complete_type_name {
                self.read_complete_tag(name)?
            } else {
                self.read_legacy_tag(name)?
            };
            if tag.size < 0 {
                return Err(format!("property {} has negative size {}", tag.name, tag.size));
            }

            let value_start = self.position()?;
            let value = self.read_value(&tag, depth)?;
            // Always resume at the size the tag declared, so a partly decoded value cannot desync the stream.
            self.seek_to(value_start + tag.size as u64)?;

            properties.push(Property { name: tag.name, array_index: tag.array_index, value });
        }
    }

    fn read_value(&mut self, tag: &TagHeader, depth: usize) -> Result<PropertyValue, String> {
        let type_nodes = tag.type_nodes.as_slice();
        let size = tag.size;
        let skipped = || PropertyValue::Skipped { skipped_type: format_type_name(type_nodes) };
        let root = type_nodes[0].name.as_str();
        let value = match root {
            "BoolProperty" => PropertyValue::Bool(tag.bool_true),
            "Int8Property" => PropertyValue::Int(self.read_u8()? as i8 as i64),
            "Int16Property" => PropertyValue::Int(self.read_i16()? as i64),
            "IntProperty" | "UInt32Property" if size == 4 => PropertyValue::Int(self.read_i32()? as i64),
            "Int64Property" | "UInt64Property" if size == 8 => PropertyValue::Int(self.read_i64()?),
            "FloatProperty" if size == 4 => PropertyValue::Float(self.read_f32()? as f64),
            "DoubleProperty" if size == 8 => PropertyValue::Float(self.read_f64()?),
            "NameProperty" | "EnumProperty" if size == 8 => PropertyValue::Name(self.read_name()?),
            // An enum-backed byte stores the enumerator name; a plain byte stores the number.
            "ByteProperty" if size == 8 => PropertyValue::Name(self.read_name()?),
            "ByteProperty" if size == 1 => PropertyValue::Int(self.read_u8()? as i64),
            "ObjectProperty" if size == 4 => PropertyValue::Object(ObjectIndex { package_index: self.read_i32()? }),
            "StructProperty" => {
                let struct_name = type_nodes.get(1).map(|n| n.name.as_str()).unwrap_or_default();
                // The legacy layout does not say which structs are native; these are, in the engine's
                // struct registry, and the size confirms it.
                let native = tag.binary_or_native.unwrap_or_else(|| is_known_native_struct(struct_name, size));
                if native {
                    match (struct_name, size) {
                        ("IntVector", 12) => PropertyValue::IntTuple(vec![
                            self.read_i32()? as i64,
                            self.read_i32()? as i64,
                            self.read_i32()? as i64,
                        ]),
                        ("IntPoint", 8) => PropertyValue::IntTuple(vec![self.read_i32()? as i64, self.read_i32()? as i64]),
                        ("Vector", 24) => PropertyValue::FloatTuple(vec![self.read_f64()?, self.read_f64()?, self.read_f64()?]),
                        _ => skipped(),
                    }
                } else if tag.binary_or_native.is_none() {
                    // Legacy layout, struct not known to be native: try nested tags, and keep the
                    // stream in sync (the caller reseeks) if it turns out to be native after all.
                    self.read_tagged_properties(depth + 1).map(PropertyValue::Struct).unwrap_or_else(|_| skipped())
                } else {
                    PropertyValue::Struct(self.read_tagged_properties(depth + 1)?)
                }
            }
            "ArrayProperty" => self.read_array(type_nodes, size)?,
            _ => skipped(),
        };
        Ok(value)
    }

    /// Arrays whose element type has a fixed binary size. Anything else is skipped.
    fn read_array(&mut self, type_nodes: &[TypeNode], size: i32) -> Result<PropertyValue, String> {
        let inner = type_nodes.get(1).map(|n| n.name.as_str()).unwrap_or_default();
        let element_size = match inner {
            "ObjectProperty" | "IntProperty" => 4,
            "NameProperty" => 8,
            _ => return Ok(PropertyValue::Skipped { skipped_type: format_type_name(type_nodes) }),
        };
        let count = self.read_i32()?;
        if count < 0 || 4 + count as i64 * element_size != size as i64 {
            return Ok(PropertyValue::Skipped { skipped_type: format_type_name(type_nodes) });
        }
        let mut elements = Vec::with_capacity(count as usize);
        for _ in 0..count {
            elements.push(match inner {
                "ObjectProperty" => PropertyValue::Object(ObjectIndex { package_index: self.read_i32()? }),
                "IntProperty" => PropertyValue::Int(self.read_i32()? as i64),
                _ => PropertyValue::Name(self.read_name()?),
            });
        }
        Ok(PropertyValue::Array(elements))
    }
}

/// Core structs with native serialization, at the size they serialize to (UE5 large world
/// coordinates: Vector, Rotator and the like hold doubles).
fn is_known_native_struct(struct_name: &str, size: i32) -> bool {
    matches!(
        (struct_name, size),
        ("IntVector", 12)
            | ("IntPoint", 8)
            | ("Vector", 24)
            | ("Vector2D", 16)
            | ("Rotator", 24)
            | ("Quat", 32)
            | ("Guid", 16)
            | ("Color", 4)
            | ("LinearColor", 16)
            | ("Box", 49)
    )
}

/// `StructProperty(IntVector(/Script/CoreUObject))` style, as UE prints an `FPropertyTypeName`.
fn format_type_name(nodes: &[TypeNode]) -> String {
    fn append(nodes: &[TypeNode], index: &mut usize, out: &mut String) {
        let Some(node) = nodes.get(*index) else {
            return;
        };
        *index += 1;
        out.push_str(&node.name);
        if node.inner_count > 0 {
            out.push('(');
            for child in 0..node.inner_count {
                if child > 0 {
                    out.push(',');
                }
                append(nodes, index, out);
            }
            out.push(')');
        }
    }
    let mut out = String::new();
    let mut index = 0;
    append(nodes, &mut index, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, inner_count: i32) -> TypeNode {
        TypeNode { name: name.to_string(), inner_count }
    }

    #[test]
    fn formats_nested_type_name() {
        let nodes = vec![node("StructProperty", 1), node("IntVector", 1), node("/Script/CoreUObject", 0)];
        assert_eq!(format_type_name(&nodes), "StructProperty(IntVector(/Script/CoreUObject))");
    }

    #[test]
    fn formats_multi_parameter_type_name() {
        let nodes = vec![node("MapProperty", 2), node("NameProperty", 0), node("IntProperty", 0)];
        assert_eq!(format_type_name(&nodes), "MapProperty(NameProperty,IntProperty)");
    }
}
