# Sentinel 4K — adaptador local de captura y cola duradera
Continúa 4J, cuyas pruebas Termux y CI el usuario confirmó en verde.
4K conserva sin modificar el coordinador 4J y sus dos bloqueos de
producción y mantenimiento; no es una versión de despliegue. Integra
la ruta SQLite del bot en modo observación/captura local autorizada,
sin importar el código del bot, sin tocar el proceso, PM2, sesión WA,
backups, repositorios, Worker o R2. La captura real no es publicable.
No se necesita token, URL, npm, ni nueva cuenta/bucket.

## 1. Instalar y probar únicamente con datos sintéticos
Descarga ZIP al almacenamiento Downloads y ejecuta desde Termux:
  cd ~
  unzip -o ~/storage/downloads/DISCONNECTION_Sentinel_Fase4K.zip &&
  cd ~/sentinel-phase4k &&
  node --test --test-concurrency=1 tests/*.test.mjs > fase4k.log 2>&1
  grep -E '^ℹ (tests|pass|fail)|^✖' fase4k.log
  node simular.mjs
Esperado: 60/60 pruebas y SENTINEL 4K · SIMULACIÓN LOCAL OK.
Si cd falla, NO ejecutes node en home; verifica el nombre del ZIP.
Node 24 (probado en 24.24.0). No se usa identidad real en las pruebas.
El laboratorio usa la implementación real de política/HTTP/coordinador
4J sobre SQLite y un bucket simulado, no Cloudflare real. Prueba una
base de ~8 MiB, delta, igualdad, pérdida de red y recibo, reintentos
exactos, restauración, transferencia de autoridad y pausa.
El ensayo unitario del CLI de captura usa un HOME sintético y verifica
que no lea ni modifique la cola anterior 4G.

## 2. Captura real limitada (solo después de las pruebas)
Con autorización para una captura del SQLite actual, ejecutar:
  cd ~/sentinel-phase4k
  node sincronizar.mjs local --una
  node sincronizar.mjs estado
  node sincronizar.mjs verificar
Verifica que la salida diga CAPTURA LOCAL OK, un frame pendiente (si
es primera captura), confirmados 0, reconstrucción autenticada y
SQLite integrity/foreign keys OK. No envíes hashes, claves ni archivos
privados. Solo comparte el resumen de terminal.
Si se requiere una observación breve adicional, y el primer ensayo
es correcto: node sincronizar.mjs local --minutos 5 --intervalo 60
Este modo NO configura sincronización periódica ni inicia procesos.
No dejes corriendo con PM2. No uses la orden pausar durante
la prueba normal; la pausa es persistente y no se revierte en 4K.

## 3. Límites y datos privados
- Ruta fija ~/DISCONNECTION/data/disconnection.db y sus WAL/SHM,
  las cuales se comprueban antes/después de la captura. Se usa SQLite
  online backup con conexión readOnly, query_only y trusted_schema OFF.
  No se usa cp de DB activa, immutable=1, VACUUM ni checkpoint del WAL.
  SQLite puede gestionar el archivo SHM de coordinación de lectores.
  Se comprueba que el inode no cambie y se limita la lectura a la DB
  identificada. No se escanea la biblioteca ni la sesión del teléfono.
- Origen WAL con DB <=16 MiB, WAL <=64 MiB y al menos 200 MiB libres
  en el directorio privado; timeout externo de captura 4 s con
  terminación confirmada del hijo, no se señaliza el proceso del bot.
  Si el origen está ocupado/desaparece, se omite o se para; no se fuerza
  una escritura. FK inválida o SQLite inválido rechaza la copia.
- Captura privada temporal ~/.sentinel-capture-4k (0700, archivos
  0600), SQLite consistente y validado; nunca se guarda claro en
  Downloads. Se elimina al finalizar. Si el SO mata abruptamente el
  lector, puede quedar una copia en claro PRIVADA: no comparte ni sube
  ese directorio. Cuando estés seguro de que el proceso murió:
  node sincronizar.mjs limpiar-temporal
  Esta operación solo elimina los temporales 4K conocidos si el PID
  de la captura ya no existe. No elimina claves, cola ni SQLite origen.
  Si falla, no uses rm -rf a ciegas; comparte el error (sin secretos).
- Cola independiente ~/.sentinel-sync-4k-stage/queue.sqlite. Modo 0700
  y archivo 0600, rollback journal y SQLite synchronous FULL. Inserción
  de ciphertext y metadatos es transaccional. Volver a abrir valida
  toda la cadena. No se almacena la DB reconstruida en la cola ni la
  clave de cifrado. Sí se conservan metadatos de ruteo/tamaño/tiempo.
- Identidad 4H privada ya existente ~/.sentinel-production-4h/identity.key
  se lee (no se modifica), y se deriva una clave distinta mediante
  HKDF-SHA256, contexto exclusivo sentinel-4k-local-stage. Los frames
  firmados con esa clave NO autentican ante el coordinador definitivo,
  incluso si alguien intentase cargarlos. No se solicita la frase
  ni se imprime una clave. No se confunde con la cola 4G ni las
  credenciales de 3B. No se convierte esta cola a producción.
- Máximo 12 tramas / 24 MiB cifrados, 10 MiB por trama, DB de cola
  hasta 32 MiB, límite de observación 10 min, capturas cada >=60 s.
  Los cambios idénticos no generan tramas. No hay descarte/rotación
  automáticos, ni se sobrescribe el historial; llena = pausa
  segura del proceso (no se afirma que datos posteriores estén copiados).
  El control RSS revisa 256 MiB entre capturas, no es un límite duro
  impuesto al proceso; el pico transitorio puede superarlo.
- CapturaTime es hora local de comienzo, no prueba de frescura ni
  sincronía con WA. Reloj hacia atrás se rechaza. local --una repetido
  conserva cola y compara con el último snapshot; no borra lo anterior.

## 4. Adaptador de publicación (solo laboratorio)
src/publish.mjs trabaja con transporte inyectado y colas mode=synthetic.
No tiene implementación de red, URL ni token. No adquiere lease.
Renueva únicamente el lease de la instancia ya autorizada por el
laboratorio, verifica rol, época e instancia y un margen de 15 s.
Comprueba hora servidor, firma de la cabeza y CAS esperado antes de
intentar PUT. El intento y el siguiente instante de backoff (5,10,20,40 s)
quedan persistentes antes del I/O. Límite 4; sin borrado aun si se agota.
Una respuesta válida exige metadata firmada exacta y storageVerified
del coordinador de confianza. Si se pierde la respuesta tras commit,
verifica cabeza firmada, descarga ciphertext y comprueba SHA-256,
vuelve a verificar cabeza y confirma localmente sin repetir PUT.
Si se pierde respuesta antes del commit, reintenta mismo ID/ciphertext
después del backoff; la política 4J conserva posibles tickets ambiguos.
No se asegura exactly-once físico; el protocolo es idempotente lógico.
Si el lease cambia o cabeza avanza inesperadamente, conserva la cola
y rechaza operación. No relabela frames ni pasa datos viejos a otra
época. Este candidato solo admite una generación inicial: la rotación,
rebase, reconciliación de huérfanos y continuidad real deberán estar
resueltos antes de producción; NO activar el bloque del coordinador.
La función de mantenimiento requiere cola sintética drenada y pausa
duradera monotónica. Ni pending ni modo stage sirven de evidencia.
El laboratorio prueba ambas atestaciones contra la política 4J.
La pausa monotónica no se libera automáticamente; no existe comando
reset, reanudar o purgar, para evitar pérdida o attest falsa.
No hay garantía de independencia de hosts, ni permiso de arranque.

## 5. GitHub Actions después del ensayo Termux
Usar el repositorio privado existente disconnection-sentinel-ci.
Copiar únicamente el contenido del paquete (src, client, coordinator,
tests, simular.mjs, sincronizar.mjs, identidad-publica.mjs, package.json,
.gitignore y LEEME.md) a fase4k. No copiar HOME, .env, bases, claves,
cifrado local ni logs. Crear .github/workflows/sentinel-runtime-4k.yml
desde ci/sentinel-runtime-4k.yml manualmente. Workflow dispatch.
La CI corre 60 pruebas, simulación, y regresión local de 4J sobre
workerd/R2/DO usando Wrangler 4.177.0. No wrangler deploy.
El script runtime es el 4J sin cambios, aprobado previamente por
el usuario; no se ejecutó workerd en el entorno creador de 4K.
Conservar REPLICA_UPLOADS=disabled y MAINTENANCE_MODE=disabled.
No abrir buckets ni habilitar facturación. Confirmar resultados CI
antes de la siguiente fase.

## 6. Pendiente
4K valida el adaptador de captura/cola local y flujo de publicación
en laboratorio. No es todavía replicación real continua: falta
vincular autoridad de producción con el estado restaurado de origen,
rotación de bases, entrega real de frames, decisión de retención,
sincronización de sesión WhatsApp y supervisión única Oracle-Termux.
La fase 4L prepara la consistencia de DB/sesión; posteriormente deberán
probarse los guardias de continuidad, failover, alertas y despliegue.
No activar el envío ni parar el bot hasta obtener autorización.
