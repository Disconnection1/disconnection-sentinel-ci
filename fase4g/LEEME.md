# DISCONNECTION Sentinel 4G — sincronización controlada, primera entrega local

## Alcance aprobado

Preparación independiente del bot, SIN despliegue, SIN activar PM2, SIN cuota
de Cloudflare y SIN modificar los respaldos actuales. El modo real de esta
entrega prepara una cola cifrada duradera **únicamente local**; no tiene
comando de publicación. Los ensayos de publicación emplean exclusivamente
datos creados dentro de una carpeta temporal sintética. El Worker candidato
se incluye separado, apagado por defecto, para una validación posterior.
No es todavía una réplica real ni un sistema de failover de WhatsApp.

### 1. Instalar y comprobar con datos sintéticos

Descargar el ZIP, extraer en el HOME privado de Termux, no en Downloads.

    cd ~
    unzip -o ~/storage/downloads/DISCONNECTION_Sentinel_Fase4G.zip
    cd ~/sentinel-phase4g
    node --test --test-concurrency=1 tests/*.test.mjs > fase4g.log 2>&1
    grep -E '^ℹ (tests|pass|fail)|^✖' fase4g.log
    node simular.mjs

Esperado: 30 pruebas aprobadas, 0 fallos y SENTINEL 4G · SIMULACIÓN OK.
La simulación elabora una SQLite ficticia con ~8 MiB de BLOBs aleatorios;
requiere Node 24 y al menos 200 MiB libres. No instala dependencias, no usa
red ni datos reales. Los datos sintéticos se eliminan al terminar. El
ensayo completo puede usar ~210 MiB o más de RAM: evitar tareas pesadas
paralelas y detener si el dispositivo tiene poco margen. No detener el bot
de producción para hacer estas pruebas.

### 2. Ensayo real local (después de validar el primer paso)

Con el bot activo, ejecutar manualmente una muestra:

    node sincronizar.mjs local --una
    node sincronizar.mjs estado

Se verifica exclusivamente ~/DISCONNECTION/data/disconnection.db en modo
WAL, usando Online Backup readOnly y query_only. No se toca la sesión de
WhatsApp, las claves reales, ni los archivos fuera de esa base y sus
sidecars. SQLite puede usar marcas de lectura SHM y breves bloqueos de
lectura. No se fuerza un checkpoint ni se escribe en el original.

Al volver a invocar el comando, conserva y verifica la cola anterior.
Si no hay cambios: "igual", 0 bytes añadidos. Si hay cambios: "delta".
Si no existía la cola: "base". Pendientes son frames cifrados locales;
no hay confirmados porque la publicación real está bloqueada.

Con una muestra correcta, se puede hacer una prueba corta de actividad:

    node sincronizar.mjs local --minutos 10 --intervalo 60
    node sincronizar.mjs estado

Duración configurable 1–15 minutos, intervalo 30–300 s. Sin demonio,
servicio de fondo, ni tareas periódicas instaladas. Ctrl+C detiene
la observación y conserva la cola. No ejecutar 4F y 4G simultáneamente
ni varios 4G en paralelo.

### Qué persiste y qué no

La carpeta ~/.sentinel-sync-4g-local (0700) contiene queue.sqlite y
key.bin (0600). La cola guarda ciphertext AES-256-GCM, IDs de integridad,
secuencia, estado y contadores; nunca guarda la base restaurada en claro
dentro del diario. La clave aleatoria local se guarda aparte del diario,
pero en el mismo directorio privado: **no protege contra un atacante que
pueda leer el directorio entero**. Es clave de ensayo local, no sistema
de custodia ni clave de recuperación para producción. No enviar esas
rutas a ChatGPT, GitHub, Cloudflare, Drive ni a terceros. No publicar la
cola real en ningún bucket, ni siquiera cifrada, hasta aprobar la política
de custodia, recuperación y tratamiento de datos.

Las capturas temporales usan ~/.sentinel-capture-4g (0700); se borran tras
la captura. Un cierre forzado del sistema puede dejar copia temporal
en claro; solo cuando no quede observador/capturador activo:

    node sincronizar.mjs limpiar-temporal

No borra la cola. La limpieza valida el lock, PID y archivos permitidos.
Si falla, consultar; no forzar borrados ni cambiar permisos. Las claves y
cola se mantienen tras el proceso para probar reapertura. No se eliminan ni
rotan automáticamente; pedir autorización específica antes de descartar
este estado. No es una copia de recuperación fuera del teléfono.

### Protecciones y límites del ensayo local

| Concepto | Límite |
|---|---:|
| SQLite origen | 16 MiB |
| WAL origen | 64 MiB |
| Frame cifrado | 10 MiB |
| Cola acumulada (base + deltas) | 24 MiB, 12 frames |
| Espacio libre inicial | mínimo 200 MiB |
| Captura | watchdog 4 s, hasta 1 s de confirmación |
| RAM observador | umbral blando 256 MiB entre muestras |
| Sesión manual | hasta 15 min |

Al alcanzar el límite se conserva toda la cola; no se borran frames ni se
crea una cadena nueva automáticamente. Se verifica AES-GCM, SHA-256,
secuencia, parentesco y reconstrucción exacta en cada reapertura. No se
procede si la fuente cambia de identidad, hay corrupción, o se detectan
rutas simbólicas no permitidas. El diario utiliza transacciones SQLite y
synchronous=FULL. Un corte tras COMMIT exige reabrir y validar el diario.
El RSS del hijo es independiente; el umbral entre muestras no equivale a
un límite físico total. Las medidas no garantizan cero pérdida de datos
ni ausencia de contención.

### Publicación y recuperación: simulación

El candidato utiliza las mismas rutas HTTP/DO/R2 verificadas en 4E,
aisladas mediante nombres y prefijo nuevos. Los tests usan un transporte
inyectado *en proceso*: ningún HTTP sale a Internet. La prueba simula
corte antes del PUT, objeto huérfano después de PUT, caída tras confirmación
remota antes del recibo, reapertura, rollback local y reintentos acotados
(4 por frame con backoff). Si la cabeza ya coincide, verifica y confirma
sin repetir PUT. No hay solicitud de publicación cuando toda la cola está
confirmada. Los permisos de publicación se verifican antes y después
de la operación, con fencing por época y comparación de cabeza. Un
propietario que pierde la autoridad queda bloqueado y su cola se
conserva; no se adquiere una época nueva sobre datos potencialmente
obsoletos. La rebase tras expiración y la reconciliación real de nodos
requieren la siguiente validación. No hay renovación de permiso en
segundo plano ni control de PM2, de modo que esto **no** garantiza aún
que dos instancias reales del bot no puedan estar activas.

### Siguiente aprobación: runtime y piloto aislados

El archivo .github/workflows/sentinel-runtime-4g.yml prepara CI manual,
incluye 30 tests, la simulación y Wrangler local en Linux. El script de
runtime arranca workerd con bindings R2/DO *locales*, credenciales
aleatorias de prueba y loopback; nunca despliega. Se validó la sintaxis
del script; falta ejecutarlo en CI. No lanzar Wrangler dev en Android,
ni usar credenciales reales para el ensayo. Ejecutarlo posteriormente
en el repositorio CI aislado (alojar el contenido del ZIP en la raíz o
ajustar working-directory). No copiar la carpeta privada de la cola.

El candidato de despliegue, NO ACTIVADO, está en coordinator/:
- Worker y bucket nuevos: disconnection-sentinel-sync-pilot.
- Durable Object nuevo SyncSentinelLease; instancia disconnection-sync-4g-v1.
- Prefijo R2: dc-sync4g-v1/. R2 Standard privado, sin acceso público.
- REPLICA_UPLOADS=disabled por defecto. Sin tareas programadas.
- Tokens nuevos y distintos para cada rol; jamás reutilizar los de 4E.
- Cotas acumuladas del piloto (no cuotas globales del proveedor):
  40 MiB reservados, 16 objetos, 32 intentos de subida, 48 lecturas,
  512 invocaciones RPC autorizadas; 10 MiB por objeto. Rechazo previo
  a R2 cuando se alcanza la cota aplicable. Sin borrado ni reset de
  presupuesto por API. Cota de prueba, no garantía de factura $0.
- No deploy ni modificación de la cuenta hasta recibir autorización.
  Antes del primer despliegue real: validar runtime, revisar consumo
  combinado de la cuenta, privacidad, respaldo de la clave fuera del
  teléfono y plan explícito de retención. El origen 4E se rechaza.

Documentación oficial para revisar antes del despliegue:
https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/
https://developers.cloudflare.com/r2/api/workers/workers-api-reference/
https://developers.cloudflare.com/workers/platform/limits/
En particular, el límite de CPU de Workers Free puede afectar una
transferencia grande; la simulación local no valida ni presupuesto ni
CPU de la cuenta real. No cambiar de plan ni generar cargos.

### Resultado previo

Linux Node v24.24.0: 30/30 pruebas aprobadas. Simulación íntegra correcta
con base ~8 MiB, un delta pequeño, recibo perdido, 2 objetos únicos,
reconstrucción y autoridad anterior bloqueada. No se accedió a producción
ni Cloudflare en las pruebas. El script de runtime real local aún no se
ejecutó, y falta validar en el Termux del usuario.
