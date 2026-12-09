trailrock_pg::audited_table! {
    #[allow(dead_code)]
    WIDGET {
        schema: "public",
        table: "widget",
        key: [tenant_id, id],
        columns: { tenant_id: keep, id: keep, name: omit },
    }
}

fn main() {}
