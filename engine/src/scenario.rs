//! The scenario DSL types: the JSON contract the oracle and the port share.

use serde::Deserialize;
use serde_json::Map;
use serde_json::Value;

#[derive(Debug)]
pub struct PortError(pub String);

impl std::fmt::Display for PortError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Deserialize)]
pub struct Scenario {
    #[serde(rename = "scenario_id")]
    pub scenario_id: String,
    pub schema: Schema,
    #[serde(default)]
    pub seed: Option<Map<String, Value>>,
    pub ops: Vec<Op>,
}

#[derive(Debug, Deserialize)]
pub struct Schema {
    pub tables: Vec<TableSpec>,
}

#[derive(Debug, Deserialize)]
pub struct TableSpec {
    pub name: String,
    pub columns: Vec<ColumnSpec>,
    #[serde(default)]
    pub relationships: Vec<RelationshipSpec>,
}

#[derive(Debug, Deserialize)]
pub struct ColumnSpec {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
    #[serde(default)]
    pub pk: bool,
    #[serde(default)]
    pub unique: bool,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub length: Option<u32>,
    #[serde(default)]
    pub fk: Option<FkSpec>,
}

#[derive(Debug, Deserialize)]
pub struct FkSpec {
    pub table: String,
    pub column: String,
}

#[derive(Debug, Deserialize)]
pub struct RelationshipSpec {
    pub name: String,
    pub target: String,
    #[serde(default)]
    pub uselist: Option<bool>,
    #[serde(default)]
    pub back_populates: Option<String>,
    #[serde(default)]
    pub remote_side: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Op {
    pub op: String,
    pub table: String,
    #[serde(default)]
    pub columns: Option<Vec<String>>,
    #[serde(default)]
    pub r#where: Vec<WhereClause>,
    #[serde(default)]
    pub order_by: Vec<OrderBy>,
    #[serde(default)]
    pub limit: Option<i64>,
    #[serde(default)]
    pub offset: Option<i64>,
    #[serde(default)]
    pub rows: Option<Vec<Value>>,
    #[serde(default)]
    pub values: Option<Value>,
    #[serde(default)]
    pub returning: Option<Vec<String>>,
    #[serde(default)]
    pub eager: Vec<EagerSpec>,
}

#[derive(Debug, Deserialize)]
pub struct WhereClause {
    pub column: String,
    pub op: String,
    #[serde(default)]
    pub value: Option<Value>,
}

#[derive(Debug, Deserialize)]
pub struct OrderBy {
    pub column: String,
    #[serde(default)]
    pub dir: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct EagerSpec {
    pub relationship: String,
}

impl RelationshipSpec {
    /// The oracle defaults a relationship to one-to-many (uselist=True).
    pub fn is_list(&self) -> bool {
        self.uselist.unwrap_or(true)
    }
}

impl Scenario {
    pub fn table(&self, name: &str) -> Option<&TableSpec> {
        self.schema.tables.iter().find(|t| t.name == name)
    }
    pub fn column(&self, table: &str, col: &str) -> Option<&ColumnSpec> {
        self.table(table)?.columns.iter().find(|c| c.name == col)
    }
    pub fn relationship(&self, table: &str, name: &str) -> Option<&RelationshipSpec> {
        self.table(table)?
            .relationships
            .iter()
            .find(|r| r.name == name)
    }
}
