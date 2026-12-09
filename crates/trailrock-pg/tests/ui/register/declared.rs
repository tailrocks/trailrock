trailrock_pg::audited_table! {
    WIDGET {
        schema: "public",
        table: "widget",
        class: personal,
        key: [tenant_id, id],
        columns: { tenant_id: keep, id: keep, name: hash, secret: omit },
    }
}

fn main() {
    let sql = WIDGET.registration_sql();
    assert!(sql.contains("REPLICA IDENTITY FULL"));
    assert!(sql.contains("'personal'"));
}
