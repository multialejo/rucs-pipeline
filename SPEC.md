# Documento de Especificaciones Técnicas: ETL Credidata

## 1. Objetivo del Proyecto
Desarrollar un pipeline ETL en formato que tome archivos de catastros del SRI descargados previamente de forma manual, ejecute una transformación ultra-rápida en memoria y realice una carga masiva optimizada hacia Firebase.

![image-20260813161126073](/home/ariel/.config/Typora/typora-user-images/image-20260813161126073.png)

## 2. Arquitectura y Stack Tecnológico

* Entorno de Desarrollo: Fedora Linux. 

* Package `etl/` con CLI (`python -m etl <subcomando>`). 

* Cada proyecto usa `python3 -m venv .venv` 

* Lenguaje: Python 3.11+.

* Procesamiento de Datos: Polars

* Almacenamiento Local (Staging): Archivos Parquet

* Origen de Datos: Archivos locales (csv)

* Base de Datos Maestra: Firebase

  

## 3. Alcance del Flujo ETL 
## Fase 1: Extracción (Extract)

* Lectura del archivo del SRI desde una carpeta local configurada.
* Uso de funciones nativas de Polars para lectura rápida.

## Fase 2: Transformación (Transform)

* Limpieza Básica: Tipado de columnas (RUC/Cédula como texto para no perder ceros a la izquierda, nombres en mayúsculas, montos como flotantes).
* Estrategia Antisupresión de Costos (Diferencial): Se leerá el estado actual de los datos (el mes anterior) y el archivo nuevo. Se ientificara únicamente los registros nuevos, eliminados o modificados. Como resultado, un DataFrame optimizado que contiene solo los "cambios quirúrgicos" a subir, protegiendo la cuota de facturación de Firebase.

## Fase 3: Carga (Load)

* Persistencia del delta: el DataFrame filtrado se escribe a `staging/delta.parquet` (row groups de 500 filas) y se libera de memoria antes de cargar.
* Lectura en streaming: la carga lee el delta de disco en lotes de 500 filas (`pyarrow` `iter_batches`), materializando solo un lote a la vez en diccionarios de Python (`to_pylist()`). La RAM de la fase de carga es mínima (constante, ~1 lote), independiente del volumen total.
* Batching en Firebase: Implementación de escrituras en lote utilizando db.batch().
* Segmentación automática de los datos en bloques de 500 registros por lote (límite de Firestore) para enviarlos en paralelo, maximizando la velocidad de subida.
* Checkpoints: cada lote confirmado se registra en `staging/checkpoints.db`; si el proceso se interrumpe, la reanudación salta los lotes ya enviados (upsert idempotente).

## 4. Diccionario de Datos:

### Campos que proporciona el SRI

**Datos Obligatorios y Fiscales**

- NUMERO_RUC: El identificador tributario principal de tu cliente.

- RAZON_SOCIAL: El nombre legal completo registrado ante la entidad tributaria.

- ESTADO_CONTRIBUYENTE: Esencial para verificar si el RUC está "Activo" antes de emitir la factura.

- OBLIGADO: Indica si el cliente está obligado a llevar contabilidad (dato requerido en la emisión de comprobantes).

**Datos de Ubicación y Sucursales**

- NUMERO_ESTABLECIMIENTO: Crucial si tu cliente tiene varias sucursales y necesitas facturar a una sede específica (ej. 001, 002).
- NOMBRE_ESTABLECIMIENTO_COMERCIAL: El nombre comercial o de fantasía del negocio, útil para buscar al cliente rápidamente en tu sistema.
- DESCRIPCION_PROVINCIA_EST / DESCRIPCION_CANTON_EST: Necesarios para registrar la dirección fiscal exacta del establecimiento.

**Clasificación Comercial**

- TIPO_CONTRIBUYENTE: Permite saber si es una persona natural o jurídica para aplicar reglas de retención o formatos visuales.
- ACTIVIDAD_ECONOMICA: Te ayuda a conocer el sector de tu cliente para segmentar tu catálogo o ajustar impuestos específicos si aplica.

**Regimenes Tributarios Especiales**

- AGENTE_RETENCION: Booleano. Idealmenete se debe registrar el Número de Resolución asignado por el SRI si tu cliente lo es.
- ESPECIAL: Booleano. Idealmenete se debe registrar el Número de Resolución específico.

### Campos obligatorios para el envío del XML (SRI)

Estos campos no los proporciona el SRI pero es imprescindible que terminen en la base de datos maestra (aunque sean con valor null):

- Correo electrónico: El campo más crítico. El SRI exige que el comprobante electrónico (XML y RIDE) sea notificado al cliente de forma obligatoria.
- Dirección completa (Matriz/Establecimiento): Aunque tu lista tiene provincia y cantón, necesitas un campo de texto libre para la calle principal, numeración e intersección. El SRI exige la dirección en el XML.
- Teléfono: Esencial para la gestión de cobranza, soporte y contacto comercial directo.

**Regímenes Tributarios Especiales**

En Ecuador, el tipo de contribuyente define leyendas obligatorias que deben imprimirse en la factura. Conviene añadir campos booleanos (Sí/No) o de selección para:

- Régimen RIMPE: Diferenciar si el cliente es RIMPE Emprendedor o RIMPE Negocio Popular (para saber si se le emite factura o nota de venta).
- Artesano Calificado: Campo para registrar el número de calificación de la Junta Nacional de Defensa del Artesano (gozan de exención de IVA)

**Contacto comercial (Opcional)**

- Nombre del contacto: Persona encargada de compras o pagos dentro de la empresa cliente.
- Días de crédito / Términos de pago: Para automatizar las fechas de vencimiento de las facturas en tu sistema.

