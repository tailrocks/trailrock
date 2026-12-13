trailrock_pg::audited_table! {
    #[allow(dead_code)]
    WIDGET {
        schema: "public",
        table: "widget",
        class: evidence,
        key: [id],
        columns: { id: keep, name: omit },
    }
}

fn main() {}
