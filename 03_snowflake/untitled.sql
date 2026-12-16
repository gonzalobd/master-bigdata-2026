


create database my_db;

create or replace table numeros (mi_numero number(5,3));

insert into numeros values (13.001);

select * from numeros;

create or replace table orders (
 order_timestamp TIMESTAMP_LTZ
);

insert into orders values (current_timestamp());

select * from orders;

select cast(cc_employees as number(15,2)) from snowflake_sample_data.tpcds_sf100tcl.call_center;

select cast(cc_employees as varchar) from snowflake_sample_data.tpcds_sf100tcl.call_center;


select cc_employees::varchar from snowflake_sample_data.tpcds_sf100tcl.call_center;

select cc_employees from snowflake_sample_data.tpcds_sf100tcl.call_center;

select cast(order_timestamp as date) from orders;


select TO_VARCHAR(86);

select TO_NUMBER(86);


describe table snowflake_sample_data.tpcds_sf100tcl.call_center;


select * from snowflake_sample_data.tpcds_sf100tcl.call_center;

select initcap(CC_MKT_CLASS) from snowflake_sample_data.tpcds_sf100tcl.call_center;

select concat(cc_name, '-',cc_class) from snowflake_sample_data.tpcds_sf100tcl.call_center;

select concat(cc_name, '-',current_date()) from snowflake_sample_data.tpcds_sf100tcl.call_center;



select extract(month from order_timestamp) from orders;

select extract(month from order_timestamp) as mes, count(*) from orders group by mes;


create or replace schema my_db.bronze;
create or replace schema my_db.silver;
create schema my_db.gold;


create or replace stage my_db.bronze.archivos;


CREATE OR REPLACE FILE FORMAT my_db.bronze.CSV_FORMAT
    TYPE = 'CSV'
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"';



use schema bronze;

CREATE OR REPLACE TABLE my_db.bronze.compras_hoy AS
SELECT
   $1 as purchaseId,
    $2 as customerId,
    $3 as productId,
    $4 as producto,
    $5 as categoria,
    $6 as cantidad,
    $7 as precioUnitario,
    $8 as importeTotal,
    $9 as pais,
    $10 as comunidadAutonoma,
    $11 as fechaCompra,
    $12 as latitud,
    $13 as longitud

FROM @ARCHIVOS
(
    FILE_FORMAT => 'CSV_FORMAT',
    PATTERN => '.*compras.csv.*'
);


SELECT * FROM COMPRAS_hoy;



CREATE OR REPLACE TABLE my_db.silver.compras (
    purchaseId VARCHAR,
    customerId VARCHAR,
    productId VARCHAR,
    producto VARCHAR,
    categoria VARCHAR,
    cantidad INTEGER,
    precioUnitario NUMBER(6,2),
    importeTotal NUMBER(6,2),
    pais VARCHAR,
    comunidadAutonoma VARCHAR,
    fechaCompra VARCHAR,
    latitud NUMBER(6,4),
    longitud NUMBER(6,4)
);

INSERT INTO my_db.silver.compras (
    purchaseId,
    customerId,
    productId,
    producto,
    categoria,
    cantidad,
    precioUnitario,
    importeTotal,
    pais,
    comunidadAutonoma,
    fechaCompra,
    latitud,
    longitud
)
SELECT
    purchaseId,
    customerId,
    productId,
    producto,
    categoria,
    cantidad::INTEGER,
    precioUnitario::NUMBER(6,2),
    importeTotal::NUMBER(6,2),
    pais,
    comunidadAutonoma,
    fechaCompra,
    latitud::NUMBER(6,4),
    longitud::NUMBER(6,4)
FROM my_db.bronze.compras_hoy;

select * from my_db.silver.compras;