# Banking Kafka Platform

Plataforma bancaria orientada a eventos para simular operaciones de cuentas y transferencias sobre una arquitectura de microservicios con Kafka, PostgreSQL y servicios Python.

El proyecto implementa actualmente un flujo base de negocio:

1. La API bancaria registra cuentas y transferencias.
2. Cada transferencia genera un evento en Kafka.
3. Un consumidor antifraude evalua el monto y actualiza el estado final.

El repositorio ya refleja la direccion tecnica del sistema, pero varias piezas siguen en stand by y todavia no forman parte del flujo operativo.

## Objetivo

Este sistema esta pensado como una base de trabajo para:

- modelar un dominio bancario simple con cuentas y transferencias;
- desacoplar la validacion posterior mediante eventos;
- preparar el terreno para ledger, notificaciones y metricas;
- ofrecer una estructura clara para evolucionar hacia una plataforma distribuida mas completa.

## Estado actual

Componentes implementados:

- `banking-api`: expone endpoints HTTP para cuentas y transferencias.
- `fraud-consumer`: consume eventos de transferencias y decide `APPROVED` o `REJECTED`.
- `postgres`: persiste cuentas, transferencias, alertas y la tabla futura de asientos contables.
- `kafka` y `zookeeper`: backbone de mensajeria del flujo.

Componentes en stand by:

- `services/ledger-consumer`
- `services/metrics-consumer`
- `services/notification-consumer`
- `infrastructure/prometheus/prometheus.yml`
- `infrastructure/grafana/dashboards`
- `packages/`

Esos directorios existen como parte del diseno del sistema, pero hoy no aportan comportamiento funcional ni contexto tecnico suficiente como para documentarlos como implementados.

## Arquitectura

```text
Cliente HTTP
    |
    v
banking-api  --->  PostgreSQL
    |
    v
Kafka topic: bank.transfers.created
    |
    v
fraud-consumer  --->  PostgreSQL
```

### Flujo principal

1. Un cliente crea una cuenta mediante la API.
2. Un cliente solicita una transferencia entre dos cuentas.
3. La API inserta la transferencia en estado `PENDING`.
4. La API publica un evento `transfer.created` en Kafka.
5. `fraud-consumer` procesa el evento.
6. Si el monto supera `500000`, la transferencia queda `REJECTED` y se registra una alerta.
7. Si no supera ese umbral, la transferencia queda `APPROVED`.

## Estructura del repositorio

```text
.
|-- docker-compose.yml
|-- infrastructure
|   |-- grafana
|   |   `-- dashboards
|   |-- postgres
|   |   `-- init.sql
|   `-- prometheus
|       `-- prometheus.yml
|-- packages
`-- services
    |-- banking-api
    |   |-- app.py
    |   |-- Dockerfile
    |   `-- requirements.txt
    |-- fraud-consumer
    |   |-- app.py
    |   |-- Dockerfile
    |   `-- requirements.txt
    |-- ledger-consumer
    |   `-- app.py
    |-- metrics-consumer
    |   `-- app.py
    `-- notification-consumer
        `-- app.py
```

## Stack tecnologico

- Python 3.12
- FastAPI
- Uvicorn
- PostgreSQL 16
- Apache Kafka
- Zookeeper
- Docker Compose
- `psycopg` para acceso a PostgreSQL
- `confluent-kafka` para publicacion y consumo de eventos

## Modelo de datos

La inicializacion de base de datos se encuentra en [infrastructure/postgres/init.sql](D:/Proyectos/banking-kafka-platform/infrastructure/postgres/init.sql:1).

Tablas definidas:

- `accounts`: cuentas bancarias con titular, CBU y saldo.
- `transfers`: transferencias emitidas por la API con estado de procesamiento.
- `ledger_entries`: reservada para la futura capa contable.
- `fraud_alerts`: alertas generadas por validaciones antifraude.

### Observaciones del modelo actual

- No hay claves foraneas entre tablas.
- No hay control de saldo insuficiente.
- No hay validacion de existencia de cuentas al transferir.
- No hay idempotencia ni esquema de reintentos.
- El ledger contable esta modelado en SQL, pero aun no implementado en servicios.

## API disponible

La aplicacion principal vive en [services/banking-api/app.py](D:/Proyectos/banking-kafka-platform/services/banking-api/app.py:1).


## Reglas antifraude actuales

El consumidor antifraude se encuentra en [services/fraud-consumer/app.py](D:/Proyectos/banking-kafka-platform/services/fraud-consumer/app.py:1).

Regla implementada:

- si `amount > 500000`, la transferencia se rechaza y se registra una fila en `fraud_alerts`;
- en cualquier otro caso, la transferencia se aprueba.

## Puesta en marcha local

Prerequisitos:

- Docker y Docker Compose disponibles en el entorno.

Comando:

```bash
docker compose up --build
```

Servicios esperados:

- API bancaria: `http://localhost:8000`
- Swagger UI: `http://localhost:8000/docs`
- Kafka externo: `localhost:9092`
- PostgreSQL: `localhost:5432`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`

Nota: aunque Prometheus y Grafana figuran en Compose, su configuracion funcional todavia no esta completa.

## Consideraciones operativas

- Las conexiones a base y Kafka estan hardcodeadas para el entorno Docker interno.
- La API persiste la transferencia antes de publicar el evento.
- Si la publicacion en Kafka falla, no existe compensacion automatica.
- El productor Kafka hace `flush()` en cada solicitud, lo cual simplifica el flujo pero penaliza rendimiento.
- El consumidor antifraude procesa en bucle y actualiza directamente la base de datos.

## Licencia

Este proyecto se distribuye bajo licencia MIT. Ver [LICENSE](D:/Proyectos/banking-kafka-platform/LICENSE:1).
