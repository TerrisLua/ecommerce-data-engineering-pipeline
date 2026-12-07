
# Olist E-Commerce Data Model

## 1. Project Overview

This project processes historical Olist e-commerce data
using a Bronze, Silver, and Gold medallion architecture.

The Gold layer will support analytics such as:

- Order volume and order status
- Sales and revenue
- Customer purchasing behavior
- Product performance
- Delivery performance

## 2. Source Table Grain

| Dataset | Grain | Candidate Key |
|---|---|---|
| olist_orders_dataset.csv | One row per order | order_id |
| olist_order_items_dataset.csv | One row per order item | order_id + order_item_id |

## 3. Observed Dataset Statistics

| Dataset | Row Count | Duplicate Keys |
|---|---:|---:|
| Orders | 99,441 | 0 |
| Order Items | 112,650 | 0 |

## 4. Relationships

Orders to Order Items:

- One order can contain multiple items.
- Each order item references one order.
- 775 orders have no matching order items.
- No order items reference nonexistent orders.

Relationship: One-to-Many (1:N), with zero items allowed
for some orders in the source dataset.

## 5. Orders and Customers

### Proposed Relationship

- Orders.order_id uniquely identifies an order.
- Orders.customer_id references Customers.customer_id.
- Customers.customer_id identifies an order-specific customer record.
- Customers.customer_unique_id identifies the underlying customer.

### Expected Cardinality

- Each order references one customer record.
- A customer record is associated with an order.
- One underlying customer may have multiple orders.

### Modeling Consideration

The Gold customer dimension should represent unique customers
using customer_unique_id rather than treating every customer_id
as a different person.

These relationships and uniqueness assumptions will be
validated against the source data.

### Verified Customer Statistics

- Total customer records: 99,441
- Distinct customer_id values: 99,441
- Distinct customer_unique_id values: 96,096
- Missing customer IDs: 0

### Key Findings

- customer_id uniquely identifies each source customer record.
- customer_unique_id identifies the underlying customer.
- One customer_unique_id can appear in multiple customer records.
- The Gold customer dimension should use customer_unique_id
  to represent distinct underlying customers.

### Verified Customer Relationship

Validation results:

- Orders without matching customer records: 0
- Customer records without matching orders: 0
- Orders.customer_id references Customers.customer_id.
- Both source tables contain 99,441 records.
- customer_id is unique in both source tables.

Cardinality:

- Orders to source customer records: 1:1
- Underlying customers to orders: 1:N

The 1:N relationship uses customer_unique_id to identify
the same underlying customer across multiple orders.

## 6. Gold Layer Analytics Requirements

The Gold layer will support the following business questions:

### Order Analytics
- How many orders are placed each month?
- What percentage of orders are canceled?
- How does order volume change over time?

### Sales Analytics
- Which products generate the most sales?
- Which product categories perform best?
- Which sellers contribute the most sales?

### Customer Analytics
- How many unique customers have purchased?
- How many customers make repeat purchases?
- Which states have the most customers?

### Delivery Analytics
- What is the average delivery time?
- What percentage of delivered orders arrive late?
- How does delivery performance differ by location?

### Payment Analytics
- Which payment methods are most commonly used?
- What is the distribution of payment values?

## 7. Modeling Considerations

- Preserve the distinction between orders and order items.
- Avoid double counting when joining one-to-many tables.
- Use customer_unique_id for distinct customer analytics.
- Define sales and revenue metrics explicitly.
- Handle missing delivery dates appropriately.
- Preserve source records while applying quality rules.


## 8. Proposed Gold Fact Table: fct_orders

### Grain

One row per order.

### Purpose

Support order volume, order status, customer purchasing,
and delivery performance analytics.

### Proposed Columns

| Column | Description |
|---|---|
| order_id | Unique business identifier for the order |
| customer_key | Foreign key referencing dim_customers.customer_key |
| customer_unique_id | Original identifier of the underlying customer |
| purchase_date_key | Foreign key referencing dim_date.date_key |
| order_purchase_timestamp | Order purchase timestamp |
| order_status | Recorded order status |
| order_delivered_customer_date | Actual delivery timestamp |
| order_estimated_delivery_date | Estimated delivery timestamp |
| order_count | Derived measure, always 1 |
| delivery_days | Derived delivery duration in days |

### Modeling Rules

- Preserve one row per order.
- Do not join order items directly without considering their grain.
- Use customer_unique_id to link orders to distinct customers.
- Keep delivery_days null when a valid delivery timestamp is unavailable.
- Define status filtering rules for reporting metrics.
- Add order-level monetary measures only after defining
  their business meaning and aggregation logic.

### Status

Proposed logical model. Final keys and transformations
will be confirmed during implementation.


## 9. Proposed Gold Fact Table: fct_order_items

### Grain

One row per order item, uniquely identified by
the combination of order_id and order_item_id.

### Purpose

Support product sales, product category performance,
seller performance, and freight analysis.

### Proposed Columns

| Column | Description |
|---|---|
| order_id | Parent order identifier referencing fct_orders.order_id |
| order_item_id | Item position within the order |
| product_key | Foreign key referencing dim_products.product_key |
| product_id | Original product identifier retained for traceability |
| seller_key | Foreign key referencing dim_sellers.seller_key |
| seller_id | Original seller identifier retained for traceability |
| shipping_limit_date | Shipping deadline |
| price | Product sales value for the individual order item, excluding freight |
| freight_value | Freight charge for the individual order item |

### Logical Primary Key

Combination of:

- order_id
- order_item_id

The combination must uniquely identify each order-item record.

### Foreign Keys

| Column | References |
|---|---|
| order_id | fct_orders.order_id |
| product_key | dim_products.product_key |
| seller_key | dim_sellers.seller_key |

### Business Keys

- product_id identifies the original source product.
- seller_id identifies the original source seller.
- order_id and order_item_id identify the original order item.

### Modeling Rules

- Preserve one row per order item.
- Ensure the combination of order_id and order_item_id is unique.
- Do not treat order_item_id as product quantity.
- Generate product_key by matching product_id to dim_products.
- Generate seller_key by matching seller_id to dim_sellers.
- Ensure generated surrogate keys remain stable across pipeline runs.
- Retain original business identifiers for traceability.
- Define which order statuses qualify for sales metrics.
- Keep product sales and freight charges as separate measures.
- Avoid double counting when combining order-level and item-level measures.
- Do not silently discard records when dimension lookups fail.

### Pending Validation

- Verify every OrderItems.product_id exists in Products.product_id.
- Verify every OrderItems.seller_id exists in Sellers.seller_id.
- Verify product and seller dimension keys remain unique.
- Verify no additional records are introduced during dimension lookups.

### Status

Proposed logical model. Final keys, data quality rules,
and transformations will be confirmed during implementation.


## 10. Proposed Gold Dimension: dim_customers

### Grain

One row per underlying customer.

### Purpose

Support unique customer counts, repeat customer analysis,
and customer geographic reporting.

### Proposed Columns

| Column | Description |
|---|---|
| customer_key | Generated surrogate key |
| customer_unique_id | Source customer business identifier |
| customer_zip_code_prefix | Customer postal code prefix |
| customer_city | Customer city |
| customer_state | Customer state |

### Business Key

customer_unique_id

### Modeling Rules

- Preserve one row per customer_unique_id.
- Do not treat customer_id as the underlying customer identifier.
- Resolve conflicting customer location attributes consistently.
- Proposed rule: Use the location associated with the latest order.
- Preserve the original customer records in Silver.
- Generate stable customer keys during Gold transformations.

### Relationships

- dim_customers.customer_key will be referenced by fct_orders.
- One customer can have multiple orders.

### Status

Proposed logical design. Final transformation and
surrogate-key logic will be confirmed during implementation.



## 11. Proposed Gold Dimension: dim_products

### Grain

One row per product.

### Purpose

Support product sales, category performance,
and product attribute analysis.

### Proposed Columns

| Column | Description |
|---|---|
| product_key | Generated surrogate key |
| product_id | Original product identifier |
| product_category_name | Original product category |
| product_category_english | Translated category |
| product_weight_g | Product weight |
| product_length_cm | Product length |
| product_height_cm | Product height |
| product_width_cm | Product width |

### Business Key

product_id

### Source Datasets

- olist_products_dataset.csv
- product_category_name_translation.csv

### Modeling Rules

- Preserve one row per product_id.
- Translate categories using the category translation dataset.
- Validate category translation coverage.
- Represent missing or unmapped categories consistently.
- Preserve missing measurements rather than inventing values.
- Generate stable product surrogate keys.
- Keep transaction prices in fct_order_items.

### Relationships

- dim_products.product_key will be referenced by fct_order_items.
- One product can appear in multiple order-item records.

### Status

Proposed logical design. Final transformations and
surrogate-key logic will be confirmed during implementation.


## 12. Proposed Gold Dimension: dim_sellers

### Grain

One row per seller.

### Purpose

Support seller performance and geographic sales analysis.

### Proposed Columns

| Column | Description |
|---|---|
| seller_key | Generated surrogate key |
| seller_id | Original seller identifier |
| seller_zip_code_prefix | Seller postal code prefix |
| seller_city | Seller city |
| seller_state | Seller state |

### Business Key

seller_id

### Source Dataset

olist_sellers_dataset.csv

### Modeling Rules

- Preserve one row per seller_id.
- Validate seller_id uniqueness.
- Standardize geographic attributes where necessary.
- Generate stable seller surrogate keys.
- Avoid introducing duplicate records during joins.

### Relationships

- dim_sellers.seller_key will be referenced by fct_order_items.
- One seller can appear in multiple order-item records.

### Pending Validation

Verify that every OrderItems.seller_id exists in Sellers.seller_id.

### Status

Proposed logical design. Final transformation and
surrogate-key logic will be confirmed during implementation.


## 13. Proposed Gold Dimension: dim_date

### Grain

One row per calendar date.

### Purpose

Support consistent daily, monthly, quarterly,
and yearly reporting across fact tables.

### Proposed Columns

| Column | Description |
|---|---|
| date_key | Integer date identifier in YYYYMMDD format |
| full_date | Calendar date |
| year | Calendar year |
| quarter | Calendar quarter |
| month | Month number |
| month_name | Month name |
| day_of_month | Day number within the month |
| day_of_week | Weekday number (Monday = 1, Sunday = 7) |
| day_name | Weekday name |
| is_weekend | Whether the date falls on Saturday or Sunday |

### Primary Key

date_key

### Source

Automatically generated calendar table.

### Modeling Rules

- Preserve one row per calendar date.
- Ensure date_key is unique and not null.
- Generate dates covering the required reporting period.
- Extend the date range when necessary.
- Use consistent calendar definitions.
- Include dates even when no orders occurred.
- Preserve full event timestamps in fact tables.
- Handle missing optional event dates consistently.

### Relationships

- fct_orders.purchase_date_key references dim_date.date_key.
- Additional date relationships may be introduced for delivery and approval dates.
- Any additional date foreign keys must be explicitly included in the relevant fact table.

### Status

Proposed logical design. Final date range,
calendar definitions, and keys will be confirmed
during implementation.

## 14. Proposed Gold Data Model Relationships

### Purpose

Document the relationships between Gold fact and dimension
tables to support consistent joins, accurate reporting,
and referential integrity validation.

### Table Relationships

| Parent Table | Child Table | Parent Key | Child Foreign Key | Cardinality |
|---|---|---|---|---|
| dim_customers | fct_orders | customer_key | customer_key | 1:M |
| fct_orders | fct_order_items | order_id | order_id | 1:M |
| dim_products | fct_order_items | product_key | product_key | 1:M |
| dim_sellers | fct_order_items | seller_key | seller_key | 1:M |
| dim_date | fct_orders | date_key | purchase_date_key | 1:M |

### Relationship Definitions

#### Customers to Orders

- One underlying customer can place multiple orders.
- Each order references one customer dimension record.
- The relationship uses customer_key.
- customer_unique_id is retained as the source business identifier.

#### Orders to Order Items

- One order can contain multiple order items.
- Each order item references one parent order.
- The relationship uses order_id.
- Orders without items are permitted where supported by source business rules.

#### Products to Order Items

- One product can appear in multiple order-item records.
- Each order item references one product.
- The relationship uses product_key.
- product_id is retained as the original source identifier.

#### Sellers to Order Items

- One seller can appear in multiple order-item records.
- Each order item references one seller.
- The relationship uses seller_key.
- seller_id is retained as the original source identifier.

#### Dates to Orders

- One calendar date can be associated with multiple orders.
- Each order references one purchase date.
- The relationship uses purchase_date_key.
- Additional date relationships may be introduced when required.

### Primary Key Definitions

| Table | Logical Primary Key |
|---|---|
| fct_orders | order_id |
| fct_order_items | order_id + order_item_id |
| dim_customers | customer_key |
| dim_products | product_key |
| dim_sellers | seller_key |
| dim_date | date_key |

### Data Modeling Considerations

- Preserve the declared grain of each fact and dimension table.
- Ensure primary keys and business keys satisfy their uniqueness rules.
- Validate foreign-key relationships before publishing Gold tables.
- Generate stable surrogate keys across incremental pipeline runs.
- Retain original business identifiers where useful for traceability.
- Avoid duplicate records caused by incorrect joins.
- Avoid double counting when combining order-level and item-level measures.
- Do not assume every order must contain an order-item record.
- Apply consistent business rules when calculating sales metrics.
- Document how missing or unmatched foreign keys are handled.

### Validation Status

| Relationship | Status |
|---|---|
| Orders to source customer records | Validated: 0 unmatched records |
| Order items to source orders | Validated: 0 unmatched records |
| Orders without matching items | Observed: 775 records |
| Order items to source products | Pending validation |
| Order items to source sellers | Pending validation |
| Gold surrogate-key relationships | Pending implementation |
| Purchase dates to dim_date | Pending implementation |

### Data Quality Requirements

The following checks will be implemented during pipeline development:

- Primary key uniqueness.
- Primary key not-null validation.
- Foreign key relationship validation.
- Duplicate record detection.
- Source-to-target row count reconciliation.
- Unmatched dimension key detection.
- Incremental processing consistency.

### Implementation Notes

Primary and foreign key relationships are part of the
logical data model.

Databricks does not automatically enforce primary key
and foreign key constraints.

Automated data quality checks will therefore be implemented
using Python, PySpark, and dbt tests.

### Status

Proposed logical relationships.

Final key generation, validation rules, and physical
table implementation will be confirmed during
Bronze, Silver, and Gold development.

## 15. Gold Layer ER Diagram

The following diagram shows the proposed relationships
between the Gold fact and dimension tables.

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : customer_key
    dim_date ||--o{ fct_orders : purchase_date_key
    fct_orders ||--o{ fct_order_items : order_id
    dim_products ||--o{ fct_order_items : product_key
    dim_sellers ||--o{ fct_order_items : seller_key
```



Step 0–1	Environment setup	Python, VS Code, Git, virtual environment	
Step 2	Data profiling	Explore CSV files, identify missing values, duplicates, relationships	
Step 3	Data modeling	Design fact tables, dimensions, keys, and relationships	
Step 4	Bronze ingestion	Load historical data and preserve raw records	
Step 5	Silver processing	Clean, standardize, validate, and deduplicate data	
Step 6	Gold transformations	Use dbt to create the actual fact and dimension tables	
Step 7	Orchestration	Automate the pipeline using Airflow	
Step 8	Testing and monitoring	pytest, dbt tests, pipeline logs, quality metrics	
Step 9	Dashboard and deployment	Streamlit, Docker, GitHub documentation	