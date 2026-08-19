use std::{collections::BTreeMap, fs, path::PathBuf};

use fh_schema::{SchemaDocument, SchemaRegistry};

fn repository_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

#[test]
fn checked_in_contract_schemas_have_valid_metadata_and_unique_versions() {
    let root = repository_root();
    let schema_dir = root.join("schemas");
    let mut paths = fs::read_dir(&schema_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".schema.json"))
        })
        .collect::<Vec<_>>();
    paths.sort();
    let expected_source = fs::read_to_string(root.join("schemas/fingerprints.json")).unwrap();
    let expected: BTreeMap<String, String> = serde_json::from_str(&expected_source).unwrap();
    let mut registry = SchemaRegistry::default();

    for path in &paths {
        let source = fs::read_to_string(path).unwrap_or_else(|error| {
            panic!("failed to read {}: {error}", path.display());
        });
        let document = SchemaDocument::parse_json(&source).unwrap_or_else(|error| {
            panic!("failed to parse {}: {error}", path.display());
        });
        assert_eq!(document.version().major(), 1);
        assert_eq!(
            expected.get(document.id().as_str()),
            Some(&document.fingerprint().to_string()),
            "schema fingerprint changed without updating its version"
        );
        registry.register(document).unwrap();
    }

    assert_eq!(registry.len(), paths.len());
    assert_eq!(expected.len(), paths.len());
}
