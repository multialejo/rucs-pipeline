# Manual de Pruebas — Pipeline ETL SRI RUC vs Emulador Firestore

Documento de referencia para reproducir las pruebas del pipeline ETL
(`python -m etl`) contra el emulador de Firestore disponible en
`localhost:8080`, usando una muestra significativa de datos (Pichincha).

---

## 1. Objetivo

Validar el comportamiento del pipeline (extracción, transformación,
delta diferencial, carga con checkpoints) contra el emulador Firestore
usando un volumen limitado de datos. Si el pipeline funciona con la
muestra, funcionará con el dataset completo en Firestore de producción.

## 2. Requisitos previos

| Requisito | Detalle |
|---|---|
| Emulador Firestore | Corriendo en `localhost:8080` (contenedor Docker, proyecto `default`) |
| Entorno Python | `.venv` con `requirements.txt` instalado |
| Datos | `datasets/SRI_RUC_Pichincha.csv` (2.137.842 filas) |
| Configuración | `.env` con `FIRESTORE_EMULATOR_HOST=localhost:8080` (el CLI lo carga con `load_dotenv()`) |

Verificación de conectividad:

```bash
curl -s http://localhost:8080/          # debe responder "Ok"
python -m etl estimate --data-dir datasets_sample/small
```

> Nota: el SDK escribe bajo el proyecto `google-cloud-firestore-emulator`.
> Las consultas REST de verificación deben usar ese proyecto (el emulador
> no separa datos por proyecto).

## 3. Preparación de la muestra

Crear el directorio de muestra **fuera** de `datasets/` (el pipeline lee
todos los `SRI_RUC_*.csv` del directorio indicado con `--data-dir`):

```bash
mkdir -p datasets_sample/full datasets_sample/small
# Muestra pequeña: primeras 200.000 líneas con cabecera
head -n 200001 datasets/SRI_RUC_Pichincha.csv > datasets_sample/small/SRI_RUC_Pichincha_small.csv
# Pichincha completo: symlink (sin duplicar 767 MB)
ln -s /home/ariel/Escritorio/rucs-pipeline/datasets/SRI_RUC_Pichincha.csv datasets_sample/full/SRI_RUC_Pichincha.csv
```

> Importante: no colocar ambos archivos en el mismo directorio — el glob
> `SRI_RUC_*.csv` los leería los dos.

## 4. Escenarios de prueba

### Escenario 1 — Sanidad sin tocar Firebase

Subcomandos puros (sin escrituras a Firestore):

```bash
python -m pytest tests/ -v                          # 7 tests unitarios
python -m etl estimate --data-dir datasets_sample/small
python -m etl transform --data-dir datasets_sample/small --output /tmp/catastro_small.parquet
python -m etl diff --data-dir datasets_sample/small
```

**Resultados esperados**

- 7/7 tests en verde.
- `estimate`: 200.000 filas, 0 descartadas, 400 lotes (÷500), nota de
  "full load inicial" (no hay `staging/previous_catastro.parquet`).
- `transform`: Parquet de 200.000 filas; RUC de 13 dígitos; establecimiento
  de 3 dígitos; `doc_id` único (`RUC_ESTABLECIMIENTO`); columnas
  enriquecidas presentes (`correo_electronico`, `direccion_completa`,
  `telefono`, `regimen_rimpe`, etc.).
- `diff`: delta = 200.000 (sin snapshot previo → full load).

**Verificación del Parquet**

```bash
python - <<'EOF'
import polars as pl
df = pl.read_parquet("/tmp/catastro_small.parquet")
print(df.shape)                                  # (200000, 29)
print(df["doc_id"].n_unique() == df.height)      # True
print(df["NUMERO_RUC"].str.len_chars().min())    # 13
EOF
```

### Escenario 2 — Carga inicial completa al emulador

```bash
python -m etl run --data-dir datasets_sample/small --reset-checkpoint
```

**Resultados esperados**

- `Emulator mode detected: connecting to localhost:8080`.
- 200.000 registros en 400 lotes, `Load completed successfully!`.
- Se crea `staging/delta.parquet` (el delta se persiste y la carga lo lee
  de disco en lotes de 500 filas, no desde RAM) y
  `staging/previous_catastro.parquet`.
- Checkpoints vacíos al terminar.

**Verificación vía REST (conteo y spot-check)**

```bash
# Conteo de documentos
curl -s -X POST \
  "http://localhost:8080/v1/projects/google-cloud-firestore-emulator/databases/%28default%29/documents:runAggregationQuery" \
  -H "Content-Type: application/json" \
  -d '{"structuredAggregationQuery":{"structuredQuery":{"from":[{"collectionId":"catastro_sri"}]},"aggregations":[{"alias":"count","count":{}}]}}'
# → integerValue: 200000

# Spot-check de un documento
curl -s "http://localhost:8080/v1/projects/google-cloud-firestore-emulator/databases/%28default%29/documents/catastro_sri/1102550116001_001"
```

### Escenario 3 — Re-ejecución sin cambios (delta vacío)

```bash
python -m etl run --data-dir datasets_sample/small
```

**Resultados esperados**

- `No changes detected. Process finished with no writes.`
- El conteo en el emulador NO cambia (200.000). Valida la supresión
  diferencial de costos.

### Escenario 4 — Delta con cambios (upserts parciales)

1. Crear un CSV modificado en un directorio aparte:
   - Cambiar `RAZON_SOCIAL` de 5 filas.
   - Añadir 3 filas nuevas con RUC ficticios de 13 dígitos (verificar que
     no colisionen con los existentes).

2. Calcular y cargar el delta:

```bash
python -m etl diff --data-dir datasets_sample/small_mod
python -m etl run --data-dir datasets_sample/small_mod
```

**Resultados esperados**

- `diff`: 200.003 filas actuales, delta = 8 (5 modificadas + 3 nuevas).
- `run`: 8 registros en 1 lote.
- Conteo final = 200.003 (sin duplicados).
- Documento modificado con el nuevo `RAZON_SOCIAL` (upsert con `merge`).
- Documentos nuevos creados.

### Escenario 5 — Checkpointing y reanudación tras interrupción

1. Preparar un estado donde el delta sea grande (p. ej. snapshot previo de
   100.000 filas y dataset de 200.000 → delta de 100.000):

```bash
python - <<'EOF'
import polars as pl
pl.read_parquet("/tmp/catastro_small.parquet").slice(0, 100_000) \
  .write_parquet("staging/previous_catastro.parquet")
EOF
```

2. Lanzar la carga en background e interrumpir a mitad (SIGTERM, ver nota):

```bash
python -m etl run --data-dir datasets_sample/small --reset-checkpoint > /tmp/load.log 2>&1 &
PID=$!
sleep 12
kill -TERM $PID
```

3. Verificar el checkpoint:

```bash
python - <<'EOF'
import sqlite3
conn = sqlite3.connect("staging/checkpoints.db")
print(conn.execute("SELECT COUNT(*) FROM completed_chunks").fetchone()[0])
EOF
# → número de lotes completados antes de la interrupción (> 0)
```

4. Reanudar sin `--reset-checkpoint`:

```bash
python -m etl run --data-dir datasets_sample/small
```

**Resultados esperados**

- Los lotes ya completados se saltan y se reanuda desde el último lote
  pendiente. La carga se reanuda leyendo el `staging/delta.parquet`
  regenerado (los `chunk_id` son estables respecto al run anterior).
- Conteo final exacto (sin duplicados ni faltantes).
- Checkpoints vacíos al completar.

> **Nota:** `SIGINT` (Ctrl+C) no interrumpe la carga en Python 3.14
> (lo ignora durante el event loop asyncio). Usar `SIGTERM`/`kill -TERM`.

### Escenario 6 — Volumen significativo (Pichincha completo)

```bash
python -m etl estimate --data-dir datasets_sample/full
python -m etl run --data-dir datasets_sample/full --reset-checkpoint
```

**Resultados esperados**

- `estimate`: 2.137.842 filas, 0 descartadas, 4.276 lotes.
- Extracción/transform/delta de 2,1M filas en <2 min (~2,3 GB RSS en esta
  fase). Durante la carga la RAM es mínima: el delta se lee de
  `staging/delta.parquet` en lotes de 500 filas desde disco.

**Limitación conocida del emulador**

El emulador Firestore es un simulador en memoria con footprint de
~9 KB/documento. La carga alcanzó 970.500 docs (45% de Pichincha) hasta
agotar el heap Java (`Xmx8g` del contenedor). Esto es un límite del
**emulador**, no del pipeline (en Firestore de producción no existe).
Para cargar el dataset completo contra el emulador se requiere
`Xmx ≥ 25 GB` y RAM del host `≥ 32 GB`.

### Escenario 7 — Reanudación ligera con `--resume` (muerte por OOM)

Simula el escenario de producción: el proceso muere por límite de RAM
durante la carga y se reanuda **sin repetir** las fases pesadas de
extracción/transformación (~11 GB de pico), solo re-cargando el delta ya
persistido en disco (RAM mínima).

1. Preparar un delta grande (igual que en Escenario 5):

```bash
python - <<'EOF'
import polars as pl
pl.read_parquet("/tmp/catastro_small.parquet").slice(0, 100_000) \
  .write_parquet("staging/previous_catastro.parquet")
EOF
```

2. Interrumpir un `run` a mitad de la carga (deja `staging/delta.parquet`
   y `staging/checkpoints.db` con los lotes completados):

```bash
python -m etl run --data-dir datasets_sample/small --reset-checkpoint > /tmp/load.log 2>&1 &
PID=$!
sleep 12
kill -TERM $PID
```

3. Reanudar en modo ligero:

```bash
python -m etl run --resume --data-dir datasets_sample/small
```

**Resultados esperados**

- NO se imprimen las fases "1. Extracting SRI CSV files..." ni
  "2. Loading data..."; el output empieza con `[resume] Reanudando carga`.
- Se saltan los lotes ya completados y se reanuda desde el siguiente.
- `Load completed successfully!` + "Snapshot previo actualizado desde
  current_catastro.parquet".
- Conteo final exacto (sin duplicados ni faltantes); checkpoints vacíos.

4. Casos de error esperados:

```bash
python -m etl run --resume --data-dir datasets_sample/small --reset-checkpoint
# → ERROR: --resume no puede combinarse con --reset-checkpoint
rm staging/delta.parquet && python -m etl run --resume --data-dir datasets_sample/small
# → ERROR: no existe staging/delta.parquet...
```

## 5. Hallazgos documentados

| Hallazgo | Detalle |
|---|---|
| Establecimientos de 4 dígitos | 111 filas con `NUMERO_ESTABLECIMIENTO` > 3 dígitos (empresas con >999 sucursales). El pipeline no las trunca; `doc_id` sigue siendo único. |
| Provincias dentro de Pichincha | El archivo de Pichincha contiene establecimientos de otras provincias (comportamiento normal del SRI). |
| Redondeo en `diff` | 99,99% se muestra como "100.0%" en el porcentaje de suprimidas (cosmético). |
| Señal de interrupción | `SIGINT` no detiene la carga; usar `SIGTERM`. |
| Capacidad del emulador | ~970K–1M documentos con heap 8 GB (ver Escenario 6). |

## 6. Limpieza y restauración

```bash
# Datos de prueba
rm -rf datasets_sample

# Estado de staging (dejar sin snapshot para un full load limpio)
rm -f staging/previous_catastro.parquet staging/current_catastro.parquet staging/delta.parquet

# Limpiar la colección de pruebas en el emulador
FIRESTORE_EMULATOR_HOST=localhost:8080 python - <<'EOF'
import asyncio
from google.cloud.firestore_v1.async_client import AsyncClient

async def main():
    db = AsyncClient()
    col = db.collection("catastro_sri")
    async for doc in col.stream():
        await col.document(doc.id).delete()
    print("colección limpiada")
    db.close()

asyncio.run(main())
EOF
```

## 7. Referencia rápida de comandos

```bash
python -m etl estimate --data-dir datasets_sample/small   # estimación sin escribir
python -m etl transform --data-dir datasets_sample/small  # CSV → Parquet
python -m etl diff --data-dir datasets_sample/small       # delta informativo
python -m etl run --data-dir datasets_sample/small        # pipeline completo
python -m etl run --data-dir datasets_sample/small --reset-checkpoint
python -m etl run --resume --data-dir datasets_sample/small   # reanudar ligero
```