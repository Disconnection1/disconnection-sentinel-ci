# DISCONNECTION Sentinel · Fase 5D
## Piloto remoto aislado de transferencia planificada

**No instalar dentro de DISCONNECTION.** No requiere crear otro bucket,
activar planes de pago, usar credenciales OCI, ni tocar PM2. Solo usa
datos sintéticos y procesos dummy del ensayo en el dispositivo que ejecuta
el cliente. Oracle y Termux son roles simulados, no dos hosts físicos.

### 1. Pruebas Termux

Node 24 y clang ya usados en 5A.2. Desde HOME:

    cd ~/sentinel-phase5d
    node supervision/compilar.mjs
    node --test --test-concurrency=1 tests/*.test.mjs > fase5d.log 2>&1
    grep -E '^ℹ (tests|pass|fail)|^✖' fase5d.log
    node simular.mjs

Se esperan 8 pruebas principales, cero fallos, y SENTINEL 5D · SIMULACIÓN LOCAL OK.
La primera prueba cubre el recorrido completo incluyendo watchdogs independientes,
la reconstrucción SQLite y de archivos sintéticos, y la persistencia en SQLite.
Las demás bloquean prueba falsa, vencimiento, doble autoridad, identidad
sustituida, corrupción, llamadas no autorizadas y exceso del presupuesto.
Las pruebas de fases anteriores no se cuentan como nuevas pruebas 5D.

### 2. GitHub CI antes de desplegar

Repositorio de pruebas existente: Disconnection1/disconnection-sentinel-ci.
Subir esta carpeta como fase5d, sin binarios .node, .env, .dev.vars, archivos
de datos, logs ni claves. La configuración del cliente vive fuera de la
carpeta, en HOME/.sentinel-5d-pilot (no subir nunca).
Crear .github/workflows/sentinel-runtime-5d.yml en main mediante la web de
GitHub usando el texto de ci/sentinel-runtime-5d.yml. Ejecutar manualmente.
No utiliza credenciales Cloudflare, no publica ni modifica recursos remotos.
Valida workerd real, Durable Object SQLite local, R2 emulado y empaquetado.
Si queda rojo, no desplegar; revisar el paso exacto que falló.

### 3. Worker aislado (solo tras CI verde)

Crear aplicación Worker desde el repositorio CI; directorio raíz
fase5d/coordinator; nombre exacto disconnection-sentinel-5d-pilot.
Compilación vacía, despliegue npx wrangler deploy; no configurar
vistas previas. Verificar que REPLICA_R2 apunte al bucket piloto
existente disconnection-sentinel-sync-pilot y que SENTINEL apunte
al Durable Object Sentinel5d creado por la migración 5d-v1.
No utilizar el bucket de respaldos reales. No cambiar los Workers antiguos.
PILOT_MODE queda disabled por defecto.

### 4. Credenciales de una campaña y prueba remota

    cd ~/sentinel-phase5d
    node piloto.mjs configurar https://disconnection-sentinel-5d-pilot.axyro.workers.dev
    node piloto.mjs secreto

Verificar que la URL sea exactamente la del nuevo Worker.
El segundo comando muestra UN JSON que contiene los tokens piloto nuevos
y claves públicas. Copiarlo completo como secreto PILOT_KEYS del Worker
en el entorno Producción. No enviarlo al chat, no ponerlo en GitHub.
No contiene la clave maestra de cifrado, que queda local en configuración
0600. No usa tokens de otras fases. En el panel cambiar PILOT_MODE a synthetic
e implementar. No volver a ejecutar configurar si ya existe.

    node piloto.mjs estado
    node piloto.mjs probar

Ejecutar probar una sola vez, con Termux en primer plano y conexión estable.
El resultado debe terminar en SENTINEL 5D · PILOTO REMOTO OK · PRODUCCIÓN NO ACCEDIDA.
Se espera propietario ninguno, época 3 y dos filas conservadas al regresar.
Tras cualquier error, NO reiniciar, regenerar credenciales, borrar el estado
local, ni repetir a ciegas: conservar recibos y compartir solo el error y
estado sin secretos. El cliente guarda la marca de intento para impedir
reinicios ambiguos. Al finalizar, desactivar PILOT_MODE (disabled).
Un diagnóstico de estado solo funciona mientras está synthetic.

## Protección y límites

- Una sola autoridad durable controla los permisos y los dos catálogos.
  Inscribe tres identidades de proceso distintas una sola vez. Las
  concesiones duran 120 s, renovables a los 30 s; la barrera local se cierra
  antes del vencimiento. La latencia del RPC de control no puede exceder 5 s.
- La entrega planificada congela las escrituras, fija el destino y exige la
  prueba de salida firmada de su propio watchdog. No hay ruta de liberación
  sin prueba ni permiso de arranque real. Se exige restaurar el par y la DB
  independiente antes de marcar el destino listo.
- El R2 solo admite objetos inmutables reservados por el coordinador, con
  SHA-256 y longitud comprobados; el cliente valida AES-GCM, firma, hashes,
  integridad SQLite y correspondencia exacta del par. No hay borrado remoto.
- Prefijo exclusivo dc-sentinel-5d-pilot-v1/. Presupuesto acumulado: 40 MiB
  reservados, 16 objetos, 32 intentos de subida, 64 lecturas, 384 RPC
  autenticados de aplicación (no es una cuota total de tráfico Cloudflare),
  2 pares. El cliente permite 180 solicitudes. Una campaña utiliza
  aproximadamente 32.1 MiB, no es una proyección de producción.
- Las cuotas de Cloudflare se comparten con el resto de la cuenta. Estos
  límites no sustituyen las cuotas de la cuenta ni garantizan factura cero.
  No activar un plan pago.
- No constituye una prueba real entre dos máquinas ni autorización para
  usar la sesión de WhatsApp. No hay failover automático de producción:
  la pérdida de red o el vencimiento sin prueba de parada bloquean
  el destino. Una pérdida total de la VM requerirá prueba independiente
  de aislamiento y barrera de arranque real. La evidencia OCI sintética
  de 5C no está expuesta en el piloto remoto.
