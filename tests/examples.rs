//! Validates the shipped example plans, MCP connection files and Compose file
//! without needing a live database (the CI test suite runs these checks).

use std::fs;
use std::path::{Path, PathBuf};

use dbchunk::mcp::load_connections;
use dbchunk::plan::Plan;

fn repo_path(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(relative)
}

#[test]
fn example_plans_parse_and_validate() {
    let dir = repo_path("examples");
    let mut plans = 0usize;
    let mut connection_files = 0usize;
    let mut files: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            matches!(
                path.extension().and_then(|e| e.to_str()),
                Some("yaml") | Some("yml")
            )
        })
        .collect();
    files.sort();

    for path in files {
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        let text = fs::read_to_string(&path).unwrap();
        assert!(!text.trim().is_empty(), "{name} is empty");
        if name.starts_with("mcp_connections") {
            let connections = load_connections(&path)
                .unwrap_or_else(|e| panic!("{name} is not a valid connection file: {e}"));
            assert!(!connections.is_empty(), "{name} has no connections");
            for connection in connections {
                assert!(!format!("{connection:?}").contains("pg@"));
                assert!(!format!("{connection:?}").contains("mysql@"));
            }
            connection_files += 1;
        } else {
            let plan: Plan = serde_yaml::from_str(&text)
                .unwrap_or_else(|e| panic!("{name} is not a valid plan: {e}"));
            plan.validate()
                .unwrap_or_else(|e| panic!("{name} failed plan validation: {e}"));
            plans += 1;
        }
    }

    assert!(plans >= 7, "expected at least 7 example plans, got {plans}");
    assert!(
        connection_files >= 2,
        "expected connection example files, got {connection_files}"
    );
}

#[test]
fn docker_compose_services_and_plan_hostnames() {
    let compose_text = fs::read_to_string(repo_path("docker-compose.yml")).unwrap();
    let compose: serde_yaml::Value = serde_yaml::from_str(&compose_text).unwrap();
    let services = compose
        .get("services")
        .and_then(|v| v.as_mapping())
        .expect("docker-compose.yml must define services");
    for service in ["postgres", "mariadb", "dbchunk"] {
        assert!(
            services
                .iter()
                .any(|(key, _)| key.as_str() == Some(service)),
            "docker-compose.yml is missing service {service:?}"
        );
    }

    let plan_text = fs::read_to_string(repo_path("examples/docker-compose-plan.yaml")).unwrap();
    let plan: Plan = serde_yaml::from_str(&plan_text).unwrap();
    plan.validate().unwrap();
    assert!(plan.source.dsn().contains("@postgres:5432"));
    assert!(plan.target.dsn().contains("@mariadb:3306"));
}

#[test]
fn documentation_files_exist() {
    for doc in [
        "README.md",
        "BENCHMARKS.md",
        "docs/architecture.md",
        "docs/plan-schema.md",
        "docs/modes.md",
        "docs/troubleshooting.md",
        "docs/mcp.md",
        "docs/diff-format.md",
        "ui/README.md",
    ] {
        let path = repo_path(doc);
        let metadata =
            fs::metadata(&path).unwrap_or_else(|e| panic!("missing documentation file {doc}: {e}"));
        assert!(metadata.len() > 100, "{doc} looks empty");
    }
}
