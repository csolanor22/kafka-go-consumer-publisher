# Guía Completa de Apache Kafka
## Documentación Técnica y Práctica

---

## Tabla de Contenidos

1. [Introducción a Kafka](#1-introducción-a-kafka)
2. [Conceptos Fundamentales](#2-conceptos-fundamentales)
3. [Arquitectura y Componentes](#3-arquitectura-y-componentes)
4. [Particiones](#4-particiones)
5. [Offset](#5-offset)
6. [Implementación en Go](#6-implementación-en-go)
7. [Administración y Operaciones](#7-administración-y-operaciones)
8. [Configuración Recomendada](#8-configuración-recomendada)
9. [Mejores Prácticas](#9-mejores-prácticas)
10. [Troubleshooting](#10-troubleshooting)
11. [Producción y Seguridad](#11-producción-y-seguridad)
12. [Patrones de Diseño](#12-patrones-de-diseño)

---

## 1. Introducción a Kafka

### ¿Qué es Apache Kafka?

Apache Kafka es un sistema de mensajería distribuido (message broker) de código abierto desarrollado por LinkedIn y donado a la Apache Software Foundation. Es una plataforma de streaming de eventos que permite publicar y suscribirse a streams de datos en tiempo real.

### Características Principales

- **Alto rendimiento**: Puede manejar millones de mensajes por segundo
- **Escalabilidad**: Horizontalmente escalable
- **Durabilidad**: Los mensajes se persisten en disco
- **Tolerancia a fallos**: Replicación y alta disponibilidad
- **Tiempo real**: Procesamiento de eventos en tiempo real

### Casos de Uso

- Comunicación entre microservicios
- Procesamiento de eventos en tiempo real
- Logs y monitoreo
- Integración de sistemas
- Event Sourcing
- Stream Processing

---

## 2. Conceptos Fundamentales

### 2.1 Topic (Tema)

Un **topic** es una categoría o nombre de feed donde se publican los mensajes. Es similar a una tabla en una base de datos o una carpeta en un sistema de archivos.

```
Topic: "user-events"
├── Mensaje 1
├── Mensaje 2
├── Mensaje 3
└── ...
```

### 2.2 Partition (Partición)

Un topic se divide en **particiones** para permitir escalabilidad y paralelismo. Cada partición es un log ordenado e inmutable.

```
Topic: "user-events" (3 particiones)
├── Partition 0: [msg1, msg2, msg3, ...]
├── Partition 1: [msg4, msg5, msg6, ...]
└── Partition 2: [msg7, msg8, msg9, ...]
```

**Características:**
- Cada partición mantiene orden interno
- Permite paralelismo en lectura/escritura
- Se distribuyen entre múltiples brokers

### 2.3 Producer (Productor)

El **producer** es la aplicación que publica mensajes en topics de Kafka.

**Responsabilidades:**
- Crear mensajes
- Asignar partición (por key o round-robin)
- Enviar mensajes al broker

### 2.4 Consumer (Consumidor)

El **consumer** es la aplicación que lee y procesa mensajes de topics.

**Responsabilidades:**
- Leer mensajes de particiones
- Procesar mensajes
- Confirmar procesamiento (commit)

### 2.5 Consumer Group

Un **consumer group** es un conjunto de consumidores que trabajan juntos para consumir un topic.

**Características:**
- Cada mensaje se entrega a un solo consumidor del grupo
- Permite balanceo de carga
- Cada grupo mantiene su propio offset

```
Consumer Group: "user-service-group"
├── Consumer 1 → Partition 0
├── Consumer 2 → Partition 1
└── Consumer 3 → Partition 2
```

### 2.6 Broker

Un **broker** es un servidor de Kafka. Un cluster de Kafka consiste en múltiples brokers.

**Funciones:**
- Almacenar mensajes
- Servir peticiones de producers y consumers
- Replicar datos

### 2.7 Offset

El **offset** es un número único que identifica la posición de un mensaje dentro de una partición.

```
Partition 0:
┌─────┬─────┬─────┬─────┐
│  0  │  1  │  2  │  3  │  ← Offset
├─────┼─────┼─────┼─────┤
│msg1 │msg2 │msg3 │msg4 │  ← Mensajes
└─────┴─────┴─────┴─────┘
```

**Tipos de Offset:**
- **Message Offset**: Posición del mensaje
- **Consumer Offset**: Última posición leída por el consumer
- **Committed Offset**: Último offset confirmado

---

## 3. Arquitectura y Componentes

### 3.1 Arquitectura General

```
┌─────────────┐
│  Producer   │ ──publish──> ┌──────────┐
│  (Tu API)   │              │  Topic   │
└─────────────┘              │ "user-   │
                              │  events" │
┌─────────────┐              └────┬─────┘
│  Consumer   │ <──consume───      │
│  (Tu API)   │                    │
└─────────────┘                    │
                                    ▼
                            ┌──────────────┐
                            │   Kafka      │
                            │   Broker     │
                            │  (kafka:9093)│
                            └──────────────┘
```

### 3.2 Flujo de Datos

#### Publicación (Producer → Kafka)

1. Producer crea mensaje
2. Kafka asigna partición (por key o round-robin)
3. Mensaje se escribe en la partición
4. Broker confirma recepción

#### Consumo (Kafka → Consumer)

1. Consumer se conecta al broker
2. Lee mensajes de particiones asignadas
3. Procesa mensajes
4. Confirma procesamiento (commit)

### 3.3 Replicación

Cada partición puede tener múltiples réplicas para alta disponibilidad:

```
Partition 0 (Replication Factor = 3):
├── Leader: Broker 1 (lee/escribe aquí)
├── Follower: Broker 2 (copia)
└── Follower: Broker 3 (copia)
```

Si el líder falla, un follower se convierte en líder automáticamente.

---

## 4. Particiones

### 4.1 ¿Por qué Particiones?

**Ventajas:**
- **Paralelismo**: Múltiples consumers pueden leer simultáneamente
- **Escalabilidad**: Puedes agregar más particiones cuando necesites
- **Distribución**: Los mensajes se distribuyen entre particiones

### 4.2 Asignación de Mensajes a Particiones

#### Por Key (Recomendado para orden)

```go
message := kafka.Message{
    Key:   []byte("user-123"),  // Misma key = misma partición
    Value: eventJSON,
}
```

**Ventaja**: Mensajes con la misma key van a la misma partición, manteniendo orden.

#### Round-Robin (Sin key)

Si no hay key, Kafka distribuye en round-robin:

```
Mensaje 1 → Partition 0
Mensaje 2 → Partition 1
Mensaje 3 → Partition 2
Mensaje 4 → Partition 0
...
```

### 4.3 Particiones y Consumer Groups

**Regla**: Un consumidor por partición en un consumer group.

```
3 particiones, 3 consumidores:
Consumer 1 → Partition 0
Consumer 2 → Partition 1
Consumer 3 → Partition 2
```

**Si hay más consumidores que particiones:**
- Los consumidores extra quedan inactivos

**Si hay más particiones que consumidores:**
- Un consumidor puede leer múltiples particiones

### 4.4 Orden de Mensajes

- **Dentro de una partición**: Orden garantizado
- **Entre particiones**: No hay garantía de orden global

**Solución**: Usa la misma key para mensajes que deben procesarse en orden.

### 4.5 Configuración de Particiones

```bash
# Crear topic con 3 particiones
kafka-topics --create \
  --topic user-events \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

**Recomendación**: 
- Desarrollo: 1-3 particiones
- Producción: 3-6 particiones (o más según necesidad)

---

## 5. Offset

### 5.1 ¿Qué es el Offset?

El offset es un número único que identifica la posición de un mensaje dentro de una partición. Es incremental y nunca se reutiliza.

### 5.2 Tipos de Offset

#### Message Offset
Posición del mensaje en la partición:
```
Partition 0:
Offset 0 → Mensaje 1
Offset 1 → Mensaje 2
Offset 2 → Mensaje 3
```

#### Consumer Offset
Última posición que el consumidor leyó:
```
Partition 0: [msg1, msg2, msg3, msg4, msg5]
             ↑
        Consumer Offset = 1
        (Ya leyó hasta msg2)
```

#### Committed Offset
Último offset confirmado por el consumer group:
```
Consumer Group: "user-service-group"
Partition 0: Committed Offset = 5
```

### 5.3 StartOffset

Define desde dónde empezar a leer cuando el consumer se conecta:

#### kafka.LastOffset (Tu configuración actual)
```go
StartOffset: kafka.LastOffset,
```
- Lee desde el final del topic
- Solo procesa mensajes nuevos
- Ignora mensajes antiguos

#### kafka.FirstOffset
```go
StartOffset: kafka.FirstOffset,
```
- Lee desde el principio
- Procesa todos los mensajes históricos

#### Offset Específico
```go
StartOffset: 100,  // Empieza desde offset 100
```

### 5.4 Commit

**Commit** es confirmar a Kafka que un mensaje fue procesado.

#### Commit Manual (Tu código)
```go
if err := handler(&event); err != nil {
    // ❌ Error → NO commit
} else {
    // ✅ Éxito → Commit
    reader.CommitMessages(ctx, message)
}
```

#### Commit Automático
```go
CommitInterval: time.Second,  // Auto-commit cada segundo
```

### 5.5 Consumer Lag

Diferencia entre el último mensaje disponible y el último offset confirmado:

```
Partition 0:
Offset:  0    1    2    3    4    5    6    7    8
        [msg1][msg2][msg3][msg4][msg5][msg6][msg7][msg8]
             ↑                    ↑
      Committed Offset = 1    Latest Offset = 8
      
      Consumer Lag = 8 - 1 = 7 mensajes
```

**Monitoreo**: Revisa el lag regularmente. Si crece, el consumer está atrasado.

---

## 6. Implementación en Go

### 6.1 Estructura del Proyecto

```
internal/
├── domain/
│   ├── events.go          # Tipos de eventos
│   └── messaging.go        # Interfaces Producer/Consumer
├── infrastructure/
│   └── kafka/
│       ├── producer.go     # Implementación Producer
│       ├── consumer.go     # Implementación Consumer
│       └── event_handler.go # Procesamiento de eventos
└── usecase/
    └── user_usecase.go     # Lógica de negocio + publicación
```

### 6.2 Domain Layer

#### events.go
```go
type EventType string

const (
    EventUserCreated EventType = "user.created"
    EventUserUpdated EventType = "user.updated"
    EventUserDeleted EventType = "user.deleted"
)

type Event struct {
    Type      EventType   `json:"type"`
    Payload   interface{} `json:"payload"`
    Timestamp int64       `json:"timestamp"`
}
```

#### messaging.go
```go
type MessageProducer interface {
    Publish(topic string, event *Event) error
    Close() error
}

type MessageConsumer interface {
    Consume(topic string, handler func(event *Event) error) error
    Close() error
}
```

### 6.3 Infrastructure Layer

#### Producer (producer.go)

```go
type KafkaProducer struct {
    writer *kafka.Writer
}

func NewKafkaProducer(broker string) *KafkaProducer {
    writer := &kafka.Writer{
        Addr:         kafka.TCP(broker),
        Balancer:     &kafka.LeastBytes{},
        WriteTimeout: 10 * time.Second,
        RequiredAcks: kafka.RequireOne,
    }
    return &KafkaProducer{writer: writer}
}

func (p *KafkaProducer) Publish(topic string, event *domain.Event) error {
    eventJSON, _ := json.Marshal(event)
    
    message := kafka.Message{
        Key:   []byte(string(event.Type)),
        Value: eventJSON,
        Time:  time.Now(),
    }
    
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    
    return p.writer.WriteMessages(ctx, kafka.Message{
        Topic: topic,
        Key:   message.Key,
        Value: message.Value,
        Time:  message.Time,
    })
}
```

**Configuraciones importantes:**
- `RequiredAcks: RequireOne`: Confirma después de 1 broker (rápido, menos seguro)
- `RequiredAcks: RequireAll`: Espera todas las réplicas (más seguro, más lento)
- `WriteTimeout`: Tiempo máximo de espera

#### Consumer (consumer.go)

```go
type KafkaConsumer struct {
    reader *kafka.Reader
    broker string
}

func (c *KafkaConsumer) Consume(topic string, handler func(event *domain.Event) error) error {
    reader := kafka.NewReader(kafka.ReaderConfig{
        Brokers:        []string{c.broker},
        Topic:          topic,
        GroupID:        "user-service-group",
        MinBytes:       10e3,  // 10KB
        MaxBytes:       10e6,  // 10MB
        CommitInterval: time.Second,
        StartOffset:    kafka.LastOffset,
    })
    
    for {
        message, err := reader.FetchMessage(ctx)
        if err != nil {
            continue
        }
        
        var event domain.Event
        json.Unmarshal(message.Value, &event)
        
        if err := handler(&event); err != nil {
            // Error: no commit
        } else {
            // Éxito: commit
            reader.CommitMessages(ctx, message)
        }
    }
}
```

**Configuraciones importantes:**
- `GroupID`: Identifica el consumer group
- `MinBytes`: Espera acumular antes de leer
- `MaxBytes`: Tamaño máximo por fetch
- `CommitInterval`: Frecuencia de auto-commit
- `StartOffset`: Desde dónde empezar

### 6.4 Use Case Layer

```go
type UserUseCase struct {
    userRepo      domain.UserRepository
    eventProducer domain.MessageProducer
    topic         string
}

func (uc *UserUseCase) CreateUser(name, email string) (*domain.User, error) {
    // Crear usuario
    user := &domain.User{...}
    uc.userRepo.Create(user)
    
    // Publicar evento
    uc.publishUserEvent(domain.EventUserCreated, user)
    
    return user, nil
}

func (uc *UserUseCase) publishUserEvent(eventType domain.EventType, user *domain.User) {
    event := &domain.Event{
        Type:      eventType,
        Payload:   userPayload,
        Timestamp: time.Now().Unix(),
    }
    uc.eventProducer.Publish(uc.topic, event)
}
```

### 6.5 Main (Inicialización)

```go
func main() {
    // Inicializar Producer
    kafkaProducer := kafka.NewKafkaProducer(broker)
    defer kafkaProducer.Close()
    
    // Inicializar Consumer
    kafkaConsumer := kafka.NewKafkaConsumer(broker)
    eventHandler := kafka.NewEventHandler()
    
    // Iniciar consumer en goroutine
    go func() {
        kafkaConsumer.Consume(topic, eventHandler.HandleEvent)
    }()
    
    // Iniciar servidor HTTP
    // ...
}
```

---

## 7. Administración y Operaciones

### 7.1 Levantar Kafka Correctamente

#### Orden de Inicio

```bash
# 1. Zookeeper primero
docker-compose up -d zookeeper

# 2. Esperar (10-15 segundos)
docker-compose ps zookeeper

# 3. Luego Kafka
docker-compose up -d kafka

# 4. Verificar
docker-compose ps
```

#### Comando Recomendado

```bash
docker-compose up -d
docker-compose ps
```

### 7.2 Ver Logs y Errores

#### Logs de Docker Compose

```bash
# Todos los logs
docker-compose logs

# Logs en tiempo real
docker-compose logs -f

# Solo Kafka
docker-compose logs -f kafka

# Últimas 100 líneas
docker-compose logs --tail=100 kafka
```

#### Logs del Contenedor

```bash
# Logs de Kafka
docker logs kafka

# Logs en tiempo real
docker logs -f kafka

# Últimas 50 líneas
docker logs --tail=50 kafka
```

### 7.3 Comandos de Administración

#### Listar Topics

```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9093 --list
```

#### Ver Detalles de un Topic

```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9093 \
  --describe --topic user-events
```

#### Crear Topic Manualmente

```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9093 \
  --create \
  --topic user-events \
  --partitions 3 \
  --replication-factor 1
```

#### Eliminar Topic

```bash
# ⚠️ CUIDADO: Elimina todos los mensajes
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9093 \
  --delete --topic user-events
```

#### Ver Mensajes en un Topic

```bash
# Desde el principio
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic user-events \
  --from-beginning

# Solo mensajes nuevos
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic user-events
```

#### Publicar Mensaje de Prueba

```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9093 \
  --topic user-events
# Escribe el mensaje y presiona Enter
```

### 7.4 Monitoreo de Consumer Groups

#### Listar Consumer Groups

```bash
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9093 --list
```

#### Ver Detalles de un Consumer Group

```bash
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --group user-service-group \
  --describe
```

**Salida:**
```
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LAG
user-service-group  user-events  0          5               2
```

- **CURRENT-OFFSET**: Último offset confirmado
- **LAG**: Mensajes pendientes de procesar

#### Resetear Offset

```bash
# ⚠️ CUIDADO: Resetea el progreso del consumer

# Resetear al inicio
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --group user-service-group \
  --reset-offsets \
  --to-earliest \
  --topic user-events \
  --execute

# Resetear al final
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --group user-service-group \
  --reset-offsets \
  --to-latest \
  --topic user-events \
  --execute
```

---

## 8. Configuración Recomendada

### 8.1 Docker Compose Mejorado

```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
      ZOOKEEPER_SYNC_LIMIT: 2
      ZOOKEEPER_INIT_LIMIT: 5
    ports:
      - "2181:2181"
    volumes:
      - zookeeper-data:/var/lib/zookeeper/data
      - zookeeper-log:/var/lib/zookeeper/log

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    depends_on:
      zookeeper:
        condition: service_healthy
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      # Identificación
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      
      # Listeners
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://kafka:9093
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT_INTERNAL
      
      # Topics
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_DEFAULT_REPLICATION_FACTOR: 1
      
      # Offsets
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS: 3
      
      # Retención (7 días)
      KAFKA_LOG_RETENTION_HOURS: 168
      KAFKA_LOG_RETENTION_BYTES: 1073741824  # 1GB
      KAFKA_LOG_SEGMENT_BYTES: 1073741824
      
      # Performance
      KAFKA_NUM_NETWORK_THREADS: 8
      KAFKA_NUM_IO_THREADS: 8
      KAFKA_SOCKET_SEND_BUFFER_BYTES: 102400
      KAFKA_SOCKET_RECEIVE_BUFFER_BYTES: 102400
      
      # Compresión
      KAFKA_COMPRESSION_TYPE: "snappy"
    volumes:
      - kafka-data:/var/lib/kafka/data

volumes:
  zookeeper-data:
  zookeeper-log:
  kafka-data:
```

### 8.2 Configuraciones Importantes

#### Retención de Mensajes

```yaml
KAFKA_LOG_RETENTION_HOURS: 168  # 7 días
KAFKA_LOG_RETENTION_BYTES: 1073741824  # 1GB máximo
```

#### Particiones por Defecto

```yaml
KAFKA_NUM_PARTITIONS: 3  # Mejor para paralelismo
```

#### Performance

```yaml
KAFKA_NUM_NETWORK_THREADS: 8  # Hilos de red
KAFKA_NUM_IO_THREADS: 8  # Hilos de I/O
```

#### Compresión

```yaml
KAFKA_COMPRESSION_TYPE: "snappy"  # Reduce tamaño
```

---

## 9. Mejores Prácticas

### 9.1 Semánticas de Entrega

#### At-most-once (Tu código actual)
```go
RequiredAcks: kafka.RequireOne,
```
- Puede perder mensajes
- Más rápido, menos seguro

#### At-least-once (Recomendado)
```go
RequiredAcks: kafka.RequireAll,
```
- Puede duplicar mensajes
- Más seguro, requiere idempotencia

**Recomendación**: Usa at-least-once y haz tu código idempotente.

### 9.2 Dead Letter Queue (DLQ)

Para manejar mensajes que fallan:

```go
if err := handler(&event); err != nil {
    // Enviar a DLQ
    dlqEvent := &domain.Event{
        Type: "dlq.message",
        Payload: map[string]interface{}{
            "original_event": event,
            "error": err.Error(),
        },
    }
    producer.Publish("dead-letter-queue", dlqEvent)
    reader.CommitMessages(ctx, message)
}
```

### 9.3 Código Idempotente

Para evitar procesar mensajes duplicados:

```go
func processMessage(message kafka.Message) error {
    // Verificar si ya procesaste
    if alreadyProcessed(message.Offset) {
        return nil  // Skip
    }
    
    // Procesar
    process(message)
    
    // Marcar como procesado
    markAsProcessed(message.Offset)
    return nil
}
```

### 9.4 Optimización de Performance

#### Producer Batching

```go
writer := &kafka.Writer{
    BatchSize: 100,        // Agrupa 100 mensajes
    BatchTimeout: 10 * time.Millisecond,
    BatchBytes: 1048576,   // 1MB por batch
}
```

#### Consumer Optimization

```go
reader := kafka.NewReader(kafka.ReaderConfig{
    MinBytes: 10e3,
    MaxBytes: 10e6,
    MaxWait: 1 * time.Second,
    ReadBatchTimeout: 10 * time.Second,
})
```

### 9.5 Retry con Exponential Backoff

```go
func PublishWithRetry(topic string, event *domain.Event, maxRetries int) error {
    for i := 0; i < maxRetries; i++ {
        err := producer.Publish(topic, event)
        if err == nil {
            return nil
        }
        time.Sleep(time.Duration(math.Pow(2, float64(i))) * time.Second)
    }
    return errors.New("max retries exceeded")
}
```

---

## 10. Troubleshooting

### 10.1 Problemas Comunes

#### Error: "Connection refused"

```bash
# Verificar que Kafka está corriendo
docker-compose ps kafka

# Verificar conectividad
docker exec -it kafka nc -zv localhost 9093
```

#### Error: "Leader not available"

```bash
# Verificar estado de brokers
docker exec -it kafka kafka-broker-api-versions \
  --bootstrap-server localhost:9093
```

#### Error: "Zookeeper connection lost"

```bash
# Verificar Zookeeper
docker-compose logs zookeeper
docker exec -it zookeeper nc -zv localhost 2181
```

### 10.2 Consumer no Recibe Mensajes

```bash
# 1. Verificar que el topic existe
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9093 --list

# 2. Verificar offset del consumer
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --group user-service-group --describe

# 3. Verificar que hay mensajes
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic user-events \
  --from-beginning --max-messages 5
```

### 10.3 Producer no Puede Publicar

```bash
# 1. Verificar conectividad
docker exec kafka kafka-broker-api-versions \
  --bootstrap-server localhost:9093

# 2. Ver logs de tu aplicación
docker-compose logs -f api
```

### 10.4 Consumer Lag Creciente

**Soluciones:**
- Aumentar número de particiones
- Aumentar número de consumers
- Optimizar procesamiento
- Usar procesamiento paralelo

---

## 11. Producción y Seguridad

### 11.1 Seguridad

#### En Desarrollo (Actual)
- Sin autenticación (PLAINTEXT)
- Aceptable para desarrollo local

#### En Producción

**SSL/TLS:**
```yaml
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: SSL:SSL
KAFKA_SSL_KEYSTORE_LOCATION: /var/private/ssl/kafka.server.keystore.jks
KAFKA_SSL_TRUSTSTORE_LOCATION: /var/private/ssl/kafka.server.truststore.jks
```

**SASL Authentication:**
```yaml
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: SASL_SSL:SASL_SSL
KAFKA_SASL_MECHANISM: SCRAM-SHA-512
```

**ACLs (Access Control Lists):**
- Control de acceso granular
- Permisos por usuario/topic

### 11.2 Replicación en Producción

```yaml
# Desarrollo
KAFKA_DEFAULT_REPLICATION_FACTOR: 1

# Producción
KAFKA_DEFAULT_REPLICATION_FACTOR: 3  # 2 réplicas + líder
```

### 11.3 Checklist para Producción

- [ ] Replication factor >= 3
- [ ] Múltiples particiones (3-6 mínimo)
- [ ] Retención configurada
- [ ] Monitoreo de lag
- [ ] Dead Letter Queue implementado
- [ ] Código idempotente
- [ ] Logging estructurado
- [ ] Métricas y alertas
- [ ] Backup de configuración
- [ ] Documentación de topics
- [ ] Testing de failover
- [ ] SSL/TLS configurado
- [ ] ACLs configurados
- [ ] Resource limits en Docker

---

## 12. Patrones de Diseño

### 12.1 Event Sourcing

Todos los cambios como eventos:
- Estado se reconstruye desde eventos
- Útil para auditoría y debugging

### 12.2 CQRS (Command Query Responsibility Segregation)

```
Commands (writes) → Kafka → Read Models
Queries (reads) → Read Database
```

### 12.3 Saga Pattern

Transacciones distribuidas mediante eventos:
- Cada servicio publica eventos de éxito/fallo
- Coordinación mediante eventos

### 12.4 Outbox Pattern

```
1. Escribe a DB + Outbox table
2. Proceso separado lee Outbox → Publica a Kafka
3. Elimina de Outbox
```

Garantiza que DB y Kafka estén sincronizados.

---

## Comandos de Referencia Rápida

### Levantar Servicios
```bash
docker-compose up -d
docker-compose ps
```

### Ver Logs
```bash
docker-compose logs -f kafka
```

### Listar Topics
```bash
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9093 --list
```

### Ver Consumer Groups
```bash
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9093 --list
```

### Ver Lag
```bash
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --group user-service-group --describe
```

### Consumir Mensajes
```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic user-events --from-beginning
```

### Publicar Mensaje
```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9093 \
  --topic user-events
```

---

## Recursos Adicionales

### Documentación Oficial
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Documentation](https://docs.confluent.io/)

### Herramientas
- **Kafka UI**: Interfaz web simple
- **Kafdrop**: UI alternativa
- **kafkacat/kcat**: CLI tool poderosa
- **Burrow**: Monitoring de lag

### Libros
- "Kafka: The Definitive Guide" (O'Reilly)
- "Designing Event-Driven Systems" (Ben Stopford)

---

## Conclusión

Apache Kafka es una plataforma poderosa para manejo de eventos y mensajería distribuida. Esta guía cubre los conceptos fundamentales, implementación práctica, administración y mejores prácticas.

**Puntos Clave a Recordar:**

1. **Particiones** permiten paralelismo y escalabilidad
2. **Offset** permite reanudar desde donde quedaste
3. **Consumer Groups** permiten balanceo de carga
4. **Replicación** proporciona alta disponibilidad
5. **Idempotencia** es crucial para at-least-once
6. **Monitoreo** de lag es esencial
7. **Dead Letter Queue** para manejar errores
8. **Seguridad** es crítica en producción

---

**Documento generado para: First Project**  
**Fecha: 2024**  
**Versión: 1.0**

