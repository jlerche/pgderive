pub struct PostgresFixture(String);
impl Drop for PostgresFixture {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &self.0])
            .output();
    }
}
pub async fn fixture() -> anyhow::Result<(PostgresFixture, pgderive::SqlConnection)> {
    let output = std::process::Command::new("docker")
        .args([
            "run",
            "--rm",
            "-d",
            "--tmpfs",
            "/var/lib/postgresql/data",
            "-e",
            "POSTGRES_PASSWORD=pgderive_test_fixture",
            "-p",
            "127.0.0.1::5432",
            "postgres:17",
        ])
        .output()?;
    anyhow::ensure!(
        output.status.success(),
        "Could not start isolated fixture PostgreSQL"
    );
    let fixture = PostgresFixture(String::from_utf8(output.stdout)?.trim().to_owned());
    let port = std::process::Command::new("docker")
        .args(["port", &fixture.0, "5432/tcp"])
        .output()?;
    let address = String::from_utf8(port.stdout)?;
    let address = address.trim();
    let dsn = format!("postgresql://postgres:pgderive_test_fixture@{address}/postgres");
    for _ in 0..100 {
        if let Ok(client) = crate::execution::connect(&dsn).await {
            return Ok((fixture, client));
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    anyhow::bail!("Isolated fixture PostgreSQL did not become ready")
}
