# Go Concurrency Guard

Un toolkit de concurrencia resiliente para Go con worker pools acotados, retries, backpressure, timeouts, cancelación, graceful shutdown y ejecución race-safe.

Go Concurrency Guard ejecuta muchos trabajos sin lanzar goroutines sin límite. El pool posee un número fijo de workers, una cola con capacidad máxima y la coordinación necesaria para reintentar, aplicar timeout, cancelar y apagar ese trabajo de forma segura.

[English](README.md)

## Problema

El punto de partida habitual es:

```go
go func() {
    task()
}()
```

Eso alcanza para una llamada aislada. No alcanza para 1.000 jobs:

```
1000 jobs
   ↓
cola limitada
   ↓
8 workers
   ↓
el job falla
   ↓
retry + backoff
   ↓
timeout / cancelación
   ↓
resultado
```

Sin un tope, el proceso crea una goroutine por job, la memoria crece con el backlog y una dependencia lenta se convierte en una caída. Esta librería mantiene la concurrencia predecible.

## Características

- `Pool[T, R]` genérico
- Número configurable de workers
- Cola con capacidad máxima
- `Submit` y `Run`
- Backpressure por bloqueo o rechazo inmediato cuando la cola está llena
- Timeout por intento
- Cancelación global con `context.Context`
- Retry con backoff fijo o exponencial y jitter
- Resultados tipados y error por job
- Panic recovery configurable
- Graceful shutdown
- Estadísticas atómicas y hooks opcionales
- Tests concurrentes, `go test -race ./...` y benchmarks

0.1 **no** incluye Redis, persistencia, workers distribuidos, Kafka, cron, dashboard, Kubernetes, prioridades, DAGs, workflows ni scheduling persistente.

## Instalación

```bash
go get github.com/erick9125/go-concurrency-guard
```

Requiere Go 1.24 o superior.

## Inicio rápido

```go
pool := guard.NewPool[int, int](
    guard.WithWorkers(4),
)

results := pool.Run(
    context.Background(),
    []int{1, 2, 3, 4, 5},
    func(ctx context.Context, value int) (int, error) {
        return value * 2, nil
    },
)
```

`Run` nunca ejecuta más de cuatro trabajos a la vez. Hay que llamar a `Shutdown` cuando el pool ya no se usa.

Ejemplos en `examples/basic`, `examples/retry` y `examples/shutdown`.

## Cola y backpressure

`WithQueueSize` fija la capacidad. Si la cola está llena:

- `BlockOnFull` (por defecto): `Submit` espera. Eso es backpressure.
- `RejectOnFull`: `Submit` devuelve `ErrQueueFull`.

## Timeouts, cancelación y retry

`WithJobTimeout` aplica un deadline a cada intento. El job tiene que observar `ctx`; Go no puede matar una goroutine que ignora la cancelación.

El contexto de `Run` o `Submit` es el padre de cada intento. Un timeout de job se puede reintentar si quedan intentos y el padre sigue vivo. La cancelación del padre y los panics no se reintentan.

Si el job devuelve un error propio tras vencer el deadline, el resultado conserva ambos: `errors.Is` reconoce `context.DeadlineExceeded` y el error del job.

```go
guard.WithRetry(guard.ExponentialBackoff{
    MaxAttempts:  3,
    InitialDelay: 50 * time.Millisecond,
    Jitter:       0.2,
})
```

`MaxAttempts` incluye el primer intento. Un job siempre se ejecuta al menos una vez, aunque una `Strategy` propia devuelva menos de 1 en `Attempts`. El jitter reparte cada espera en `[delay*(1-jitter), delay*(1+jitter)]`; el backoff exponencial recorta ese rango en `MaxDelay`. Un `Delay` o `InitialDelay` en cero usa 100 ms.

## Panic recovery y shutdown

La recuperación de panics está activa por defecto. Un panic se convierte en `*PanicError` y el worker sigue vivo. `errors.Is` reconoce `ErrPanic` y también el error original, si el job hizo panic con uno. Los panics no se reintentan.

Un job que termina su goroutine con `runtime.Goexit` (por ejemplo, con `t.FailNow`) falla con `ErrJobExited`. No se reintenta y el pool reemplaza el worker.

`Shutdown` deja de aceptar trabajo y espera los jobs enviados. Si el contexto vence, cancela los jobs, completa los que seguían en cola y devuelve `ctx.Err()`. Después de apagar el pool, `Submit` devuelve `ErrPoolClosed`.

`Shutdown` se puede volver a llamar, por ejemplo para seguir esperando tras un timeout. Cada llamada respeta su propio `ctx`, y si vence cancela los jobs restantes. No se debe llamar desde un job del mismo pool con un contexto sin límite: el job se esperaría a sí mismo.

## Estadísticas y hooks

Con el pool en reposo, `Submitted` es igual a `Succeeded + Failed`. Los jobs con timeout o cancelados forman parte de `Failed`. Los envíos que no entran en la cola no cuentan como enviados; solo los rechazados con `ErrQueueFull` suman en `Rejected`.

`JobInfo.Index` coincide con `Result.Index`, y `JobInfo.ID` es único en el pool, lo que distingue jobs de distintas llamadas a `Run`. `OnSubmit` termina antes de que empiecen los demás hooks del mismo job, así que conviene que sea rápido: retrasa el job y ocupa un worker.

Los jobs que un `Shutdown` vencido descarta de la cola nunca empiezan: disparan `OnFailure` con `Attempt` 0 y sin `OnStart`.

## Tests

```bash
go test ./...
go test -race ./...
go vet ./...
```

## Limitaciones

Solo in-process. Cancelación cooperativa. Un job que llama a `Run`, o espera un `Future`, de su propio pool puede bloquearse cuando todos los workers están esperando: para trabajo anidado hay que usar otro pool. Sin rate limiter, cola persistente, prioridades ni DAGs en 0.1.

## Contribuir

Ver [CONTRIBUTING.md](CONTRIBUTING.md).

## Licencia

MIT. Ver [LICENSE](LICENSE).
