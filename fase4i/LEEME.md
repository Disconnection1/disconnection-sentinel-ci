# Sentinel 4I — coordinador candidato de producción
Este paquete sigue 4G.2 y 4H. No se despliega todavía. La entrada real
coordinator/src/index.mjs tiene PRODUCTION_READY=false. Incluso si
REPLICA_UPLOADS se cambia a enabled, no permite adquirir permisos, subir
objetos ni leer réplicas. Solo ofrece estado autenticado de configuración.
La simulación activa el núcleo con credenciales, clave, datos y R2 falsos.
No toca ~/DISCONNECTION, PM2, sesiones, backups 3B, cola real 4G o piloto.
No instala paquetes en Termux ni usa Internet en las pruebas Node.

## 1. Validación en Termux
    cd ~
    unzip -o ~/storage/downloads/DISCONNECTION_Sentinel_Fase4I.zip &&
    cd ~/sentinel-phase4i &&
    node --test --test-concurrency=1 tests/*.test.mjs > fase4i.log 2>&1
    grep -E '^ℹ (tests|pass|fail)|^✖' fase4i.log
    node simular.mjs
Esperado: 19 tests, 19 pass, 0 fail; SENTINEL 4I · SIMULACIÓN LOCAL OK.
Si el ZIP no está en Downloads, comprobar ls -lh ~/storage/downloads/*4I*.zip.
No ejecutar las pruebas desde home si cd falla.
Después del éxito dar el resultado antes de publicar nada.

## 2. Identidad pública (no necesaria para las pruebas)
La clave definitiva 4H ya está en el teléfono. No crear otra.
    cd ~/sentinel-phase4i
    node identidad-publica.mjs
Lee únicamente la identidad 4H privada, comprobando sus permisos, y
muestra rol, REPLICA_KEY_ID (huella SHA-256 contextual) y
REPLICA_VERIFY_KEY (clave pública Ed25519). Ambos son identificadores
públicos, no permiten descifrar. No imprime la clave AES ni la semilla
de firma. No conecta ni modifica la identidad. En Oracle, una vez se
importe el sobre 4H con rol oracle, deberán coincidir ambos valores.
No pegar tokens, clave AES ni frase en un chat. No copiar identity.key
a GitHub. La clave AES jamás se configura como variable de Worker.
El Worker usará dos tokens nuevos, diferentes y secretos. Aún no se
generan ni se reutilizan los de los pilotos. Guardarlos por separado
por nodo cuando se autorice el despliegue.

## 3. Protocolo y seguridad
Mantiene las tramas cifradas 4G (AES-GCM y SHA-256), añade a la metadata
una firma Ed25519 de la huella de clave, identidad del permiso, época,
generación, stream, secuencia, padre, cabeza esperada, ID de ciphertext,
tamaño, tipo db-only y la fecha declarada de captura en ms UTC. La
semilla de firma se deriva de la clave 4H vía HKDF con etiqueta exclusiva;
el Worker verifica con la clave pública, sin conocer ni poder descifrar
la base. La firma se valida antes de reservar o escribir R2. El lector
vuelve a verificar firma, ciphertext, cadena, hash SQLite, integrity_check
y foreign_key_check con cabeza fijada y posterior comprobación.
No se usa la fecha de commit como sustituto de la captura.
Admisión: máximo 5 s de adelanto, máximo 24 h de antigüedad, no retroceder
respecto del head anterior. El lector considera claimed-fresh si la
captura firmada tiene edad 0..120 s según reloj del coordinador y es
la generación actual. Un lector de generación anterior nunca indica
claimed-fresh. Es una declaración autenticada del capturador, no una
prueba independiente de que el reloj o el capturador son correctos.
El mecanismo no incluye la sesión WhatsApp; kind es db-only y el operador
no puede convertirlo en un checkpoint completo por una etiqueta.
No se autoriza arrancar bots por ningún estado del coordinador.

## 4. Presupuesto persistente global
SQLite del Durable Object, transacción de cargo separada antes de la
operación, luego transacción de reserva/confirmación. Un único objeto de
coordinación para los dos roles. Los rechazos posteriores al cargo y
reintentos consumen cuota; los cuerpos/rutas inválidos, autenticación
fallida y firma inválida rechazados en el edge no llegan a la cuota DO.
Los contadores cuentan RPC autenticadas, no miden todo el tráfico HTTP
del proveedor. Por ejemplo upload puede consumir dos RPC (reserve y
confirm). Se reserva conservadoramente 1 operación A y 2 B por intento de
upload antes de HEAD/PUT/HEAD y 1 B por lectura antes de GET; una reserva
ambigua ocupa espacio aunque no se sepa si R2 recibió el archivo.
No hay reset manual desde HTTP y los límites del almacenamiento persisten
al cambiar el día/mes. Reloj hacia atrás denegado.
Límites propuestos (NO cuotas del proveedor ni garantía de coste cero):
- 512 MiB / 512 objetos (incluye huérfanos y reservas).
- 10 MiB por frame / 64 MiB por cadena / máximo 49 frames.
- RPC de control 4000/día UTC y 120000/mes; las consultas status tienen
  sublímite 800/día y 24000/mes. La renovación 30 s tiene margen separado
  del tráfico de datos; sugerencia futuras consultas standby cada 120 s.
- RPC de datos 8000/día UTC y 240000/mes.
- R2 60000 A y 180000 B al mes UTC, reservados en el ledger.
Si se agota el presupuesto de datos durante una subida, no se confirma
el frame. La reserva queda para reanudación si autoridad y CAS siguen
válidos. El permiso de réplica sigue sujeto a su propia cuota de control;
si ésta se agota no se renueva. No se debe activar un plan pagado.
Las cuentas de R2, DO y Workers se comparten con otros recursos;
las cotas del programa no impiden consumo fuera de este coordinador.

## 5. Recuperación, retención y fallos
Al reintentar el mismo ID y metadata firmada, se consulta el objeto y
se utiliza el checksum existente sin sobrescribir ni repetir PUT si ya
existe. Si se corta red tras reservar o durante confirmación, el catálogo
retiene la reserva. Una confirmación comprueba lease, CAS y cadena en
una transacción; si se pierde autoridad no se registra como confirmado.
El lector nunca lee reservas no confirmadas. Tras cambiar de época el
nuevo propietario tiene que leer y validar la cabeza actual y crear una
base NUEVA con nuevo stream, generation+1 y CAS al último head confirmado.
No relabelar un delta pendiente de otra época. Si se perdió una captura
no confirmada, no se presupone recuperada: futura rebase deberá revisar
si hay escrituras no replicadas. No existe adaptador de la cola real 4G
a este protocolo todavía, no resetearla ni intentar migrarla.
Mantiene catálogo de todas las reservas y generaciones confirmadas.
Las dos últimas generaciones completas son los únicos manifiestos
consultables. retention-preview solo enumera candidatos confirmados
anteriores a esas dos generaciones, con al menos 24 h desde su commit.
No incluye objetos no confirmados. Es un prelistado, NO autorización
de borrado. No prueba las dos restauraciones recientes, ni reserva
ventana exclusiva ni conoce pendientes en cola local; esos requisitos
de 4H serán necesarios para ejecutar una futura limpieza. No hay DELETE,
ni reducción de reservas ni cron de borrado. Si se alcanza la cota,
se pausa publicación; preservar último respaldo verificado. Será
necesario implementar GC con evidencia de restauración, inventario y
borrado conservador antes de uso continuo.

## 6. Prueba del runtime (siguiente aprobación)
Incluye coordinator/scripts/runtime-local.mjs y plantilla
ci/sentinel-runtime-4i.yml. En CI Linux, usar el repositorio privado
disconnection-sentinel-ci existente, bajo carpeta fase4i. La plantilla
workflow se añade manualmente en GitHub si el PAT no tiene workflow
scope. No subir datos ni secretos. La prueba instala Wrangler fijado
en la versión del candidato anterior (4.177.0), genera una copia temporal
de configuración y un entrypoint exclusivo de simulación; wrangler
dev --local, puerto loopback, R2 y DO con nombres de laboratorio y
credenciales falsas. Primero prueba el entrypoint de producción
bloqueado aun con variable enabled, luego una copia local activa.
Verifica firma, reinicio de runtime con estado, recuperación y autoridad.
No usa wrangler deploy. No necesita otra cuenta, bucket ni Worker.
Esta prueba se ha escrito y comprobado sintácticamente, pero no se
ejecutó en el entorno de creación porque Wrangler/workerd no estaban
instalados. No presentarla como aprobada hasta que salga verde.
No ejecutar Wrangler en Termux Android.

## 7. Despliegue futuro (NO ejecutar ahora)
Nombre reservado de Worker y bucket privado Standard:
disconnection-sentinel-replica. Clase DO: ProductionReplica.
Ruta del objeto en R2: dc-replica4i-v1/. No utilizar buckets piloto ni
respaldos automáticos. Configuración separada REPLICA_PROTOCOL=
sentinel-4i-v1, REPLICA_UPLOADS=disabled, ORACLE_TOKEN y TERMUX_TOKEN
nuevos (secretos), REPLICA_KEY_ID y REPLICA_VERIFY_KEY públicos derivados
de la identidad 4H. El repositorio de la réplica debe contener solo
coordinator/src, package.json, wrangler.jsonc; nunca un entrypoint activo
del laboratorio o credenciales. No desplegar sin revisión de pruebas
de runtime y autorización específica. El bloqueo de código no se quita
hasta demostrar integración con cola, GC, captura DB/sesión coherente,
custodia en ambos nodos y fencing/supervisor PM2 independiente. La
pérdida de heartbeat por sí sola no es autorización para iniciar Termux.
No crear otro piloto. No activar cargos, nuevos productos o facturación.

## Fuentes técnicas
Cloudflare SQLite-backed Durable Object Storage API (transactionSync):
https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/
R2 Workers API (conditional put y SHA-256):
https://developers.cloudflare.com/r2/api/workers/workers-api-reference/
Web Crypto (Ed25519 importKey y verify):
https://developers.cloudflare.com/workers/runtime-apis/web-crypto/
Configuración Wrangler:
https://developers.cloudflare.com/workers/wrangler/configuration/
