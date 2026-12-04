# Kafka Go Payments
Simulacion de flujo de eventos de ordenes de pago utilizando **Golang**, **Apache Kafka (KRaft mode)**, **Docker Compose** y **Kafka UI**.

## Estructura de proyecto
```text 
.
├── consumer
│   └── main.go
├── docker-compose.yml
├── go.mod
├── go.sum
├── main
├── producer
│   └── main.go
└── README.md


+----------+     +-------+     +----------+
| Producer | --> | Kafka | <-- | Consumer |
+----------+     +-------+     +----------+
```

## Producer (Golang)
Simula trafico peuso-real
Libs:
  - context
  - log
  - segmentio/kafka-go 


## consumer (Golang)
- [] consumir varios eventos

## Run Local
### Requisitos
- GO 1.22+ instalado
- Docker y Docker compose activos

## Up Kafka y Kafka utilizando
```bash
docker  compose up -d 

go mod tidy 

go run ./consumer

go run ./producer

```

## Reset 
```bash
docker compose down -d 
```
