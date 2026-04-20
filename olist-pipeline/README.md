# Olist E-Commerce ETL Pipeline

Pipeline de datos end-to-end para el dataset público de e-commerce brasileño Olist.  
Demuestra un flujo completo de ingeniería de datos: ingesta, transformación, calidad y orquestación.

![CI](https://github.com/TU_USUARIO/olist-pipeline/actions/workflows/ci.yml/badge.svg)

---

## Arquitectura

```
[CSVs Olist]
     │
     ▼
[Airflow DAG]  ──── ingesta diaria (schedule: 6am UTC)
     │
     ▼
[PostgreSQL — raw layer]
  raw.orders
  raw.order_items
  raw.customers
  raw.products
  raw.sellers
  raw.order_reviews
  raw.order_payments
     │
     ▼
[dbt — transformación + tests]
  staging/ (views — limpieza y tipado)
    stg_orders
    stg_order_items
  marts/ (tables — listas para negocio)
    fct_sales_summary
    dim_seller_performance
     │
     ▼
[PostgreSQL — DW layer]
  Listo para conectar a Metabase / Grafana / cualquier BI
```

## Stack

| Capa | Tecnología |
|------|-----------|
| Orquestación | Apache Airflow 2.8 |
| Transformación | dbt-postgres 1.7 |
| Almacenamiento | PostgreSQL 15 |
| Infraestructura | Docker Compose |
| CI/CD | GitHub Actions |
| Lenguaje | Python 3.11 + SQL |

## Modelos dbt

### Staging (views)
- **stg_orders** — limpieza de tipos, cálculo de `delivery_delay`
- **stg_order_items** — normalización de precios, cálculo de `total_amount`

### Marts (tables)
- **fct_sales_summary** — fact table de ventas entregadas con métricas de pago, reseñas y logística
- **dim_seller_performance** — performance por vendedor con `seller_tier` (top / good / average / at_risk)

## Resultados del pipeline

- **100k+ órdenes** procesadas por ejecución
- **8 tablas raw** ingestadas con metadatos de auditoría (`_ingested_at`, `_source_file`)
- **Data quality checks** automáticos antes de cada transformación
- **dbt tests** en cada ejecución: uniqueness, not_null, accepted_values

## Quickstart

### Requisitos
- Docker + Docker Compose
- Dataset Olist (descargalo de [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce))

### Setup

```bash
# 1. Clonar el repo
git clone https://github.com/TU_USUARIO/olist-pipeline.git
cd olist-pipeline

# 2. Copiar los CSVs de Olist a ./data/
cp ~/Downloads/archive/*.csv ./data/

# 3. Levantar los servicios
docker-compose up -d

# 4. Esperar ~30s e ir a Airflow
open http://localhost:8080
# usuario: admin | contraseña: admin

# 5. Activar el DAG "olist_etl_pipeline" y ejecutarlo
```

### Ejecutar dbt manualmente

```bash
docker-compose exec airflow-scheduler bash
cd /opt/airflow/dbt_project
dbt run --profiles-dir .
dbt test --profiles-dir .
dbt docs generate && dbt docs serve --port 8081
```

## Estructura del proyecto

```
olist-pipeline/
├── dags/
│   └── olist_etl_pipeline.py   # DAG principal con 8 tasks
├── dbt_project/
│   ├── models/
│   │   ├── staging/             # Vistas de limpieza
│   │   └── marts/               # Tablas de negocio
│   ├── tests/                   # Tests personalizados
│   ├── dbt_project.yml
│   └── profiles.yml
├── docker/
│   └── init-multiple-dbs.sh
├── data/                        # CSVs de Olist (gitignored)
├── docker-compose.yml
├── requirements.txt
└── .github/workflows/ci.yml
```

## Decisiones de diseño

**¿Por qué PostgreSQL y no BigQuery/Snowflake?**  
Para correr localmente sin costo. La arquitectura es idéntica — solo cambia el conector en `profiles.yml`.

**¿Por qué dbt con `replace` en staging?**  
Dataset estático para demo. En producción usaría `incremental` con `unique_key` para procesar solo registros nuevos.

**¿Por qué no usar el Airflow KubernetesPodOperator?**  
Complejidad innecesaria para este scope. En un entorno productivo con alto volumen, sería el siguiente paso natural.

---

## Contacto

¿Necesitás un pipeline similar para tu empresa?  
**tunombre@gmail.com** | [LinkedIn](https://linkedin.com/in/tuusuario)
