# DISCONNECTION Sentinel · Fase 4E — escala sintética

La fase 4D.3 Fix 1 completó la transferencia de autoridad en R2 real.
4E mide un caso cercano al tamaño de SQLite del bot (~8 MiB), con
BLOBs aleatorios difíciles de comprimir, un cambio de filas y un cambio
de 4 KiB dentro de un BLOB. No usa datos reales ni abre DISCONNECTION.

## Paso 1: solo medición y pruebas locales (ahora)

Descarga el ZIP a Download, descomprímelo en el directorio privado de Termux:
```bash
cd ~
unzip -o ~/storage/downloads/DISCONNECTION_Sentinel_Fase4E.zip
cd ~/sentinel-phase4e
node medir.mjs
```

Debe terminar con SENTINEL 4E · MEDICIÓN LOCAL OK. Informa del tamaño,
tiempo, CPU y RSS. El RSS es del proceso Node, no del teléfono completo.
La medición no utiliza red ni Cloudflare. A continuación ejecutar:
```bash
node --test --test-concurrency=1 coordinator/tests/*.test.mjs client/tests/*.test.mjs tests/*.test.mjs > fase4e.log 2>&1
grep -E '^ℹ (tests|pass|fail)|^✖' fase4e.log
```
Se ejecuta con concurrencia uno para limitar consumo en Termux. Esperado:
117 pruebas, 117 aprobadas, 0 fallos. Conviene tener al menos 200 MiB libres
de almacenamiento privado y cerrar tareas pesadas antes de la prueba.
La medición no crea credenciales ni conserva la base artificial.

## Qué se ha preparado

- Base SQLite sintética media de ~8.1 MiB, con datos aleatorios de prueba.
- Capturas transaccionales de SQLite, compresión, AES-GCM, delta de páginas,
  y reconstrucción comprobada con SHA-256 y quick_check.
- Campaña completa sintética con reintento idempotente y cambio de
  titular Oracle → Termux, validada localmente con R2 simulado.
- Checkpoint privado: metadatos pequeños y frames por SHA-256 en archivos
  0600; evita duplicar el frame de ~8 MiB en cada guardado de metadatos.
  La clave sintética está en el checkpoint privado, no protege frente
  a alguien que pueda leer esa misma carpeta. No usarlo como gestor real
  de claves. No subir los archivos privados, ni claves, ni datos a Git.
- Límites exclusivos del nuevo piloto, revisión del Worker/DO, protección
  contra autoridad antigua, pausa en desactivación e interrupciones, y
  hasta dos rebases si vence el permiso antes de confirmar.
- Métricas de cliente por categoría (tiempo total/máximo, número de
  llamadas y rechazos, bytes de cuerpos solicitados/lecturas verificadas).
  Los bytes solicitados no son los bytes exactos facturados o consumidos
  en la red: cabeceras, reintentos y cuerpos rechazados pueden diferir.
  La CPU del Worker deberá consultarse en métricas de Cloudflare. La CPU
  del cliente no mide la CPU de Cloudflare.

## Límites: piloto nuevo, aislado del 4D.3

| Recurso | Límite acumulado |
|---|---:|
| Almacenamiento reservado remoto R2 | 40 MiB (40 mebibytes) |
| Un frame cifrado | 10 MiB |
| IDs reservados | 10 |
| Intentos de subida | 24 |
| Lecturas de objetos | 32 |
| RPC autenticadas en DO | 256 |
| HTTP por ejecución del cliente | 80 |
| Frames locales privados | 64 MiB; 24 archivos |
| Reintentos de red | 1 por operación permitida |
| Rebase por vencimiento | 2 durante la campaña |

La campaña normal espera dos bases (~16 MiB en total), un delta, y un
reintento exacto de una base (3 objetos únicos, 4 intentos de subida).
Los intentos reservan presupuesto antes de R2. Cada intento autorizado
como máximo hace dos HEAD y un PUT; cada lectura autorizada hace un GET.
Por tanto, hasta 24 operaciones A y 80 operaciones B en R2 por piloto.
No se reinician cuotas ni se borran objetos automáticamente. Las cotas
locales/DO no controlan solicitudes de tráfico ajenas ni la factura global.
40 MiB son aproximadamente 0.42% de la franquicia R2 Standard de 10 GB-mes
si se mantienen un mes completo. Revisar consumo total de la cuenta y
Workers Free antes de crear recursos. R2 Standard incluye un millón de
operaciones A y diez millones B al mes, egress gratuito. Los límites
pueden cambiar; comprobar documentación y panel.

Workers Free tiene 10 ms de CPU por invocación y 128 MB de memoria.
Una transferencia grande puede exceder CPU aunque el tamaño HTTP y la
cuota R2 sean válidos. La implementación actual usa un buffer de hasta
10 MiB, un frame por petición, checksum validado por R2 y solicitudes
acotadas. NO se garantiza que funcione en la nube con ese límite.
Si falla CPU/timeout, detener, conservar el checkpoint, diagnosticar y
considerar una fase de segmentación en frames menores; no subir de plan
ni repetir a ciegas. La cuota máxima de R2 no es un compromiso de coste.

Referencias oficiales:
https://developers.cloudflare.com/workers/platform/limits/
https://developers.cloudflare.com/r2/pricing/
https://developers.cloudflare.com/durable-objects/platform/pricing/

## Paso 2: CI aislada — después de aprobar el Paso 1

Incluye .github/workflows/sentinel-runtime-4e.yml y
coordinator/scripts/runtime-scale.mjs. Ejecutar el workflow desde un
repositorio CI separado del de despliegue; ajustar working-directory si
se aloja en subcarpeta. Usa Wrangler 4.177.0 fijado, Node 24 y workerd
local, R2 local y Durable Object local; no despliega en Cloudflare,
no usa cuenta, no utiliza los tokens reales. Comprueba una interrupción
del cliente antes de liberar Oracle y reinicio con configuración
desactivada/activada. El script está preparado y pasó comprobación
sintáctica; la ejecución real en Wrangler/CI está aún pendiente.

## Paso 3: Cloudflare real — requiere autorización posterior

No realizar en el Paso 1 ni crear recursos sin autorización.
Ámbito exclusivo (no reutilizar recursos 4D.3):
- Worker EXACTO: disconnection-sentinel-scale-pilot.
- Bucket R2 privado Standard EXACTO: disconnection-sentinel-scale-pilot.
- Protocolo: disconnection-sentinel-scale-pilot-4e-v1.
- Clase DO nueva: ScaleSentinelLease; instancia disconnection-scale-4e-v1.
- Prefijo R2 de ensayo dc-scale4e-v1/.
- Configuración predeterminada REPLICA_UPLOADS=disabled,
  sin dominios públicos para R2, sin previews y sin tareas programadas.
- Subir solo coordinator/ a un nuevo repositorio de despliegue del piloto.
  No subir scripts de laboratorio, claves, bases, cliente o checkpoint.
- Mantener el Worker 4D.3, el bucket 4D.3, respaldos principales y
  Sentinel principal sin cambios y desactivados donde corresponda.
- Revisar cuotas y plan gratuitos; si solicita pago, detenerse.

Solo una vez aprobado el despliegue y confirmado el binding:
```bash
cd ~/sentinel-phase4e
node piloto.mjs configurar https://disconnection-sentinel-scale-pilot.SUBDOMINIO.workers.dev
```
Sustituir SUBDOMINIO por el real. No reutiliza los tokens 4D.3;
genera claves sintéticas privadas nuevas en
~/.config/disconnection-sentinel-scale-pilot-4e/keys.json. No conecta.
Con `node piloto.mjs token oracle` y `node piloto.mjs token termux`
añadir en privado ORACLE_TOKEN y TERMUX_TOKEN como secretos al nuevo
Worker. Nunca compartirlos ni guardarlos en Git.

Solo después de la autorización de prueba, habilitar REPLICA_UPLOADS,
esperar la propagación y comprobar la versión y estado:
```bash
node piloto.mjs estado
node piloto.mjs estado-local
```
Debe mostrar época 0, cabeza vacía, 0 objetos e intentos y sin checkpoint.
El cliente rechaza la revisión anterior y el host antiguo, así como un
piloto que ya tenga datos. Ejecutar una vez:
```bash
node piloto.mjs probar
```
Esperado: SENTINEL 4E · PILOTO ESCALA R2 OK. En caso de fallo, desactivar
REPLICA_UPLOADS, revisar diagnóstico y NO repetir probar. Usar
`node piloto.mjs estado-local` sin red. Solo previa autorización y con
causa tratada, reanudar el checkpoint con `node piloto.mjs reanudar`.
Si un proceso abrupto queda bloqueado, consultar antes de eliminar
run-4e.lock; no arrancar dos procesos. Al finalizar parar la prueba
y desactivar REPLICA_UPLOADS; dejar los datos sintéticos para análisis.
No instalar en PM2 ni iniciar el bot. Después medir métricas del Worker
y R2 en el panel, sin exponer tokens y sin afirmar que es CPU/latencia
de producción.

Pendiente: runtime real aislado, ensayo en nube y medición de CPU en
Cloudflare, y luego diseño de replicación real continua de datos.

Nota de recursos: la medición independiente local marcó 137.4 MiB RSS
pico; el ensayo completo con R2 simulado y checkpoint, 264.6 MiB de RSS
pico en nuestro entorno. En Termux puede ser diferente y la prueba de
inmediato no debe ejecutarse en paralelo. Si el sistema está muy justo
de memoria, detener y avisar antes de intentar subir a la nube.
