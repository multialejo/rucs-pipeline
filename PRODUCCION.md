# Runbook de Producción — Carga del Catastro SRI a Firebase Firestore

Guía operativa para cargar el dataset completo (7M+ registros) a la
instancia de Firestore de producción, ejecutada desde una máquina
dedicada. El pipeline NO se modifica; se usan las opciones estándar de
CLI y variables de entorno del SDK.

---

## 1. Requisitos de la máquina de carga

| Requisito | Detalle |
|---|---|
| RAM libre | **≥ 16 GB** (pico ~10-11 GB durante extracción/transform/delta — medido a ~1,1 KB/fila en Polars). La fase de carga en sí es de RAM mínima: el delta se lee de `staging/delta.parquet` en lotes de 500 filas desde disco |
| Python | ≥ 3.11 con `.venv` y `requirements.txt` instalado |
| Datos | Repo completo con `datasets/` (~2,8 GB, 24 CSVs provinciales) |
| Credenciales | `serviceAccountKey.json` con rol de escritura en Firestore (Cloud Datastore User) |

Verificar RAM antes de empezar:

```bash
free -h          # Mem disponible ≥ 16 Gi
```

## 2. Configuración de entorno (CRÍTICO)

Editar `.env` en la raíz del repo — **debe contener solo**:

```
GOOGLE_APPLICATION_CREDENTIALS=/ruta/al/serviceAccountKey.json
```

> ⚠️ **ELIMINAR** cualquier línea de `FIRESTORE_EMULATOR_HOST` y
> `GCLOUD_PROJECT=demo-test`. Si quedan, el pipeline imprime
> `Emulator mode detected` y **NO escribe en producción**.

El proyecto se toma del propio service account key (`project_id`),
no hace falta configurar `GCP_PROJECT_ID`.

**Prueba de modo**: al ejecutar cualquier `run`, el log debe decir:

```
Production mode detected: connecting to GCP Firestore
```

Si aparece `Emulator mode detected`, detener e inspeccionar `.env`.

## 3. Checklist pre-vuelo

```bash
# 1. RAM suficiente
free -h

# 2. Estimación (no escribe nada)
python -m etl estimate
#   → Registrar: filas a upsert, lotes (÷500), filas descartadas
#   → Debe decir "no hay snapshot previo -> full load inicial"
#     (si existe staging/previous_catastro.parquet, será un delta parcial)

# 3. Probe de conectividad y permisos (solo lectura)
GOOGLE_APPLICATION_CREDENTIALS=/ruta/al/serviceAccountKey.json python - <<'EOF'
from google.cloud.firestore_v1.async_client import AsyncClient
import asyncio

async def main():
    db = AsyncClient()
    cols = [c.id async for c in db.collections()]
    print("proyecto:", db.project)
    print("colecciones:", cols)
    db.close()

asyncio.run(main())
EOF
#   → Debe imprimir "proyecto: credidata" y listar colecciones sin error
```

**Estado de staging esperado para un full load limpio:**

```bash
ls staging/          # solo checkpoints.db (sin previous_catastro.parquet)
```

> Durante el `run` se genera `staging/delta.parquet` (delta persistido que
> la carga lee de disco en lotes de 500 filas, manteniendo la RAM mínima en
> la fase de carga). Se regenera en cada ciclo; al terminar,
> `previous_catastro.parquet` se actualiza como base del próximo delta.

## 4. Ejecución de la carga

```bash
nohup python -m etl run --collection catastro_ruc > /tmp/prod_load.log 2>&1 &
```

- Colección destino: `catastro_ruc` (un documento por sucursal,
  `doc_id = NUMERO_RUC + "_" + NUMERO_ESTABLECIMIENTO`).
- **Duración estimada: 30-60 min** para 7M registros (2-5k writes/s
  sostenidos; el límite de Firestore es 10k writes/s).
- **Costo estimado (plan blaze):** 7M writes ≈ **$12.60**
  (20k writes/día gratis; después $0.18 / 100k writes).

### Monitoreo

```bash
tail -f /tmp/prod_load.log          # progreso en bloques de 100 lotes
ps -o pid,etime,%cpu,rss -C python  # consumo de RAM
```

> El stdout del log se actualiza en bloques (buffering); el progreso
> aparece en ráfagas. La carga es segura de interrumpir en cualquier
> punto.

### Interrupción y reanudación

- **Señal correcta:** `kill -TERM <PID>` (SIGINT/Ctrl+C es ignorado por
  Python 3.14 durante el event loop).
- Los lotes confirmados quedan en `staging/checkpoints.db`.
- **Reanudar** (sin `--reset-checkpoint`, mismo dataset):

```bash
python -m etl run --collection catastro_ruc
```

- Los lotes ya completados se saltan (upsert idempotente, sin duplicados).

### Reanudación ligera con `--resume` (muerte por RAM / OOM)

Cada `run` repite la fase extract/transform/delta (~11 GB de pico). Si la
máquina no da para esa fase, reanudar con `--resume` **salta esa fase por
completo** y solo re-ejecuta la carga en streaming desde
`staging/delta.parquet` (RAM mínima, ~1 lote de 500 filas). Repitiendo
este comando se completa el dataset con recursos moderados:

```bash
python -m etl run --resume --collection catastro_ruc
```

- Requiere que exista `staging/delta.parquet` (lo escribe el `run` anterior
  antes de cargar). Si no existe, termina con error indicando que se
  ejecute primero `run` sin `--resume`.
- **Nunca** combinar con `--reset-checkpoint` (borraría los lotes ya
  cargados) ni modificar los CSVs entre reintentos (desplazaría la
  numeración de lotes).
- Al completar, promueve `staging/current_catastro.parquet` a
  `previous_catastro.parquet`, preservando el delta diferencial del
  siguiente ciclo. Si ese archivo no existe, lo notifica y el próximo
  `run` recomputará el delta completo (upsert idempotente, solo costo de
  escrituras).

## 5. Verificación post-carga

```bash
# Conteo total de documentos
GOOGLE_APPLICATION_CREDENTIALS=/ruta/al/serviceAccountKey.json python - <<'EOF'
from google.cloud.firestore_v1.async_client import AsyncClient
import asyncio

async def main():
    db = AsyncClient()
    col = db.collection("catastro_ruc")
    total = await col.count().get()
    print("total docs:", total[0][0].value)
    db.close()

asyncio.run(main())
EOF
#   → Debe coincidir con las filas del estimate (full load)
```

- **Spot-checks:** consultar 2-3 `doc_id` concretos (formato
  `1712345678001_001`) y validar campos críticos (`ESTADO_CONTRIBUYENTE`,
  `RAZON_SOCIAL`, columnas enriquecidas).
- Confirmar que el run finalizó con `Load completed successfully!` y que
  se creó `staging/previous_catastro.parquet` (habilita el delta del
  próximo ciclo). `staging/delta.parquet` queda como artefacto
  inspeccionable del último ciclo.

## 6. Ciclos siguientes

| Ciclo | Comando | Resultado esperado |
|---|---|---|
| Re-ejecución mismo dataset | `python -m etl run --collection catastro_ruc` | `No changes detected` — 0 escrituras |
| Mes siguiente (CSV nuevo) | `python -m etl run --collection catastro_ruc` | Delta quirúrgico: solo filas nuevas/modificadas → costo mínimo |

> ⚠️ No borrar `staging/previous_catastro.parquet` entre ciclos: es la
> base del diferencial que suprime escrituras innecesarias.

## 7. Seguridad

- `serviceAccountKey.json` y `.env` **nunca** se commitean.
- Agregar al `.gitignore`: `serviceAccountKey.json`, `.env`.
- Rotar la key en Firebase Console si alguna vez se expone.
- El archivo de staging (`checkpoints.db`, `*.parquet`) no contiene datos
  sensibles del SRI (solo hashes/ids de referencia), pero se recomienda
  mantener el repo con acceso restringido.

## 8. Referencia rápida

```bash
# Producción (máquina dedicada)
export GOOGLE_APPLICATION_CREDENTIALS=/ruta/al/serviceAccountKey.json   # o en .env
python -m etl estimate
nohup python -m etl run --collection catastro_ruc > /tmp/prod_load.log 2>&1 &
tail -f /tmp/prod_load.log
kill -TERM <PID>                                   # si hay que interrumpir
python -m etl run --collection catastro_ruc        # reanudar (re-transforma)
python -m etl run --resume --collection catastro_ruc  # reanudar ligero (solo carga)
```