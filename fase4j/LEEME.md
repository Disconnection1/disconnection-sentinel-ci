# Sentinel 4J — candidato de mantenimiento y retención controlada
Continúa el coordinador 4I y conserva identidad pública y formato de tramas
4I. 4I pasó por Termux y GitHub Actions según el usuario; 4J modifica el
núcleo, agrega tablas y requiere repetir las pruebas. No se instala sobre
un coordinador activo. Producción nunca fue habilitada. La entrada real
tiene dos bloqueos de código PRODUCTION_READY=false y MAINTENANCE_READY=false.
Cambiar variables del panel no habilita las escrituras ni la limpieza.
No se crean buckets/repositorios/Workers, no se usa R2 real ni PM2.
No toca las claves 4H, los backups 3B, la base del bot ni la cola real 4G.

## 1. Termux: pruebas y simulación
  cd ~
  unzip -o ~/storage/downloads/DISCONNECTION_Sentinel_Fase4J.zip &&
  cd ~/sentinel-phase4j &&
  node --test --test-concurrency=1 tests/*.test.mjs > fase4j.log 2>&1
  grep -E '^ℹ (tests|pass|fail)|^✖' fase4j.log
  node simular.mjs
Esperado: 35 pruebas aprobadas y SENTINEL 4J · SIMULACIÓN LOCAL OK.
Si falta ZIP: ls -lh ~/storage/downloads/*4J*.zip y comprobar nombre.
No ejecutar comandos desde home si cd falla. Node 24, sin npm ni red.
La simulación usa SQLite sintético y R2/DO simulados, nunca producción.
Las 19 regresiones 4I y 16 pruebas adicionales 4J pasaron en Node 24.24.0.

## 2. Diseño de retención
Una generación consta de una base y sus deltas. Conservamos las dos
últimas generaciones completas; al confirmar la base de generación N,
la generación N-2 se marca retirada con hora del coordinador.
La gracia es 24 h DESDE EL RETIRO, no desde commit ni captura.
No se seleccionan metadatos legacy sin retiro confirmado. No se
selecciona un objeto por nombre aportado por el cliente o por listado
de bucket; el catálogo autorizado decide un conjunto completo de una
generación retirada (máximo 49 objetos por campaña).
Se exige que los manifiestos actual y anterior estén completos.
Las reservas no confirmadas se conservan; protegen también sus
generaciones y referencias parent/expectedHead. Si un PUT anterior pudo
quedar en curso por recepción ambigua, el ticket persistente protege la
generación completa. Nunca expiran tickets automáticamente. Un ticket
indeterminado requiere futura revisión/reconciliación autorizada.
Una vez confirmado un ID, un reintento duplicado no lo vuelve a crear
si desapareció de R2; en ese caso da OBJECT_INTEGRITY.
No se autoriza el borrado de huérfanos, respaldos 3B o stickers.
El espacio reservado por huérfanos puede seguir ocupando la cuota.

## 3. Flujo de mantenimiento (laboratorio, no ejecutar en producción)
- gc-open: solo propietario de lease vigente y CAS exacto de head actual
  y anterior. Selecciona la generación elegible más antigua. Persiste
  job e items y activa pausa de publicación en coordinador.
- gc-attest: cada rol autenticado Oracle y Termux declara su cola
  pausada/vacía y reconstruye AMBAS generaciones mediante firma Ed25519,
  SHA-256, AES-GCM, SQLite integrity_check y foreign_key_check. La
  atestación firmada incluye job UUID, rol, heads exactas, hashes de las
  bases reconstruidas, reloj del coordinador, clave pública asociada,
  pending=0 y paused=true. Las dos deben coincidir y tener <=5 min de
  antigüedad. No se acepta otra época/rol de publicación sin rearmar.
- gc-arm: propietario vigente acepta ambas evidencias y arma el job.
  Las publicaciones permanecen bloqueadas; lecturas y lease se permiten.
- gc-step: el DO obtiene el siguiente ID no confirmado como borrado y
  registra claim persistente. La API no recibe un ID arbitrario. Worker
  comprueba el checksum/tamaño si existe, borra solo esa clave exacta,
  y comprueba HEAD ausente. Si la clave ya estaba ausente, no repite
  DELETE. El ack transaccional guarda lápida, borra reserva de catálogo
  y reconoce liberación exacta de bytes. Si HEAD/DELETE falla, conserva
  espacio y claim para reintento posterior.
- gc-close: desbloquea publicación solo después de confirmar todos los
  items. Si se perdió receipt, gc-status conserva el plan/estado.
- gc-abort: únicamente antes de CUALQUIER claim, no tras un borrado
  ambiguo. Si lease se pierde durante R2 I/O, nuevo propietario puede
  renovar evidencias, rearmar job e intentar el mismo ID. No se relabela
  el claim anterior ni se arranca un bot. Si falta evidencia o hay
  checksum incorrecto, la limpieza se bloquea y se conserva el estado.
Los jobs no caducan ni liberan la pausa por timeout. Dos llamadas
concurrentes pueden redirigirse al mismo objeto; solo un ack libera
espacio. La autoridad anterior no puede confirmar borrados tras perder
lease. No se prometen exactamente-una-vez DELETE, se garantiza
idempotencia lógica bajo el catálogo y acceso exclusivo del Worker.
No usar lifecycle global de R2 ni otros escritores/deleters fuera del
control de Sentinel: el API delete no es una transacción distribuida.

## 4. Cuotas y límites
Se mantienen 512 MiB y 512 objetos; 10 MiB/frame, 64 MiB/cadena.
La cuota reservada de tráfico 4I (8000 RPC datos/día, 240000/mes,
180000 HEAD/GET B/mes) se reparte: hasta 400 RPC/día y 12000/mes
para mantenimiento, hasta 3000 HEAD B/mes para comprobaciones GC
(2 por claim antes de I/O); las rutas de datos ordinarias quedan con
7600/día, 228000/mes y 177000 B/mes respectivamente. Los contadores de
mantenimiento persisten y tienen reloj monotónico común con los de
datos. DELETE Object es gratis según documentación de R2, pero los
HEAD consumen clase B y la operación consume Worker/DO.
La cuota de control y el límite de consultas de estado se conservan.
Las pruebas de restauración usan presupuesto de datos ordinario, por
lo que en caso de agotamiento podrían impedir limpieza hasta el
siguiente periodo. No se aumenta plan ni se garantiza coste cero.
Máximo 4096 tickets ambiguos y 200000 lápidas. Las lápidas evitan la
reutilización de ciphertext borrado. Si se llega al límite, parar y
revisar antes de rotar namespace. No hay compactación de lápidas ni
borrado automático de huérfanos aún. Estos límites son decisiones
propuestas, no límites reales del proveedor. El consumo de otros Workers
y buckets no se mide por estos contadores.

## 5. Alcance y requisitos pendientes
Los dos roles son procesos simulados, con credenciales y SQLite falsos.
La función attestMaintenance exige un adaptador assertQuiescent que
verifique pausa y cola drenada antes/después de las restauraciones.
Por ahora solo se invoca en laboratorio; no hay integración real con
la cola 4G y no se puede declarar pausada una cola real a ciegas.
La firma demuestra que el rol con la clave compartida declaró el
resultado de restauración; no demuestra independencia física de hosts,
ni integridad futura si alguien modifica el bucket fuera del Worker.
Las reconstrucciones siguen siendo db-only; no acreditan sesión de
WhatsApp ni permiso para arrancar PM2. No se activa automatización por
heartbeat, supervisor/fencing de procesos ni producción. Para operación
continua faltan el adaptador de la cola real, captura DB/sesión, y la
política autorizada de reconciliación de huérfanos/tickets. La limpieza
pasa por una ventana explícita de mantenimiento; no se programa cron.

## 6. GitHub Actions (tras confirmación de ensayo local)
El paquete contiene coordinator/scripts/runtime-local.mjs y plantilla
ci/sentinel-runtime-4j.yml. Se utilizará el repositorio privado
disconnection-sentinel-ci existente, directorio fase4j. No crear nuevo
repositorio de despliegue ni bucket. La prueba Linux instala Wrangler
4.177.0 como antes, usa wrangler dev --local, UUID/credenciales falsas,
y una copia temporal con TEST_OFFSET solo en entrypoint de ensayo para
simular que pasaron 24 h. Recorre bloqueo de producción, base/delta,
transferencia, persistencia, dos atestaciones, DELETE ID específico,
reinicio, liberación de cupo y restauración de ambas generaciones.
El entrypoint habilitado se genera temporalmente y nunca se sube al
Worker real. El script tiene validación sintáctica; workerd no estaba
instalado en el entorno creador, por lo que se debe probar en CI antes
de considerarlo aprobado. No ejecutar Wrangler en Termux.
No subir secrets ni datos. No ejecutar wrangler deploy.
En la configuración candidata siguen los nombres finales previstos
disconnection-sentinel-replica y REPLICA_R2, no se crean ahora.
REPLICA_UPLOADS=disabled y MAINTENANCE_MODE=disabled.

## Referencias oficiales consultadas
https://developers.cloudflare.com/r2/api/workers/workers-api-reference/
https://developers.cloudflare.com/r2/reference/consistency/
https://developers.cloudflare.com/r2/pricing/
