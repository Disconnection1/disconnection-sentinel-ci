# DISCONNECTION Sentinel · Fase 5E
## Ensayo remoto de dos equipos y preparación del guard de producción

**NO instalar dentro de DISCONNECTION, no detener el bot, no cambiar PM2.**
Se ejecuta el cliente de Oracle en una VM Linux existente y el de Termux
en Android. Son procesos de ensayo, con SQLite y sesión sintéticos. No
se genera consumo artificial permanente ni se usa información real.
La fase 5D ya validó el protocolo contra R2 remoto en un único equipo;
5E separa los clientes, tokens y watchdogs.

### 1. Termux: pruebas locales

Desde HOME, con Node 24 y clang (ya usados en 5A.2):

    unzip -o ~/storage/downloads/DISCONNECTION_Sentinel_Fase5E.zip
    cd ~/sentinel-phase5e
    node supervision/compilar.mjs
    node --test --test-concurrency=1 tests/*.test.mjs > fase5e.log 2>&1
    grep -E '^ℹ (tests|pass|fail)|^✖' fase5e.log
    node simular.mjs

Se esperan 9 tests, 9 pass, 0 fail. La simulación debe acabar en
SENTINEL 5E · SIMULACIÓN MULTINODO OK. La primera prueba automatizada
usa dos procesos Node independientes y SQLite de unos 8 MiB mediante
HTTP loopback con R2 emulado. La simulación manual utiliza una base
pequeña para ahorrar recursos. No afirma haber probado dos equipos
físicos; ello se valida mediante la ejecución separada del paso 5.

Auditoría opcional de producción, solo lectura, sin acceder a datos:

    node guard/auditar.mjs "$HOME/DISCONNECTION" "$(pm2 pid DISCONNECTION)"

Si el proceso no está en ejecución, omitir el PID. La auditoría solo
comprueba el index.js, package.json (cuenta scripts de arranque,
sin imprimirlos) y cwd del PID indicado. Es una comprobación parcial,
no demuestra todos los caminos de arranque o detención. El archivo
guard/entry-guard.mjs es una barrera candidata cerrada por defecto:
rechaza cualquier permiso del piloto, no autoriza ningún arranque
real. NO importarla en producción todavía; bloquearía el bot.

### 2. GitHub CI

Repositorio existente Disconnection1/disconnection-sentinel-ci.
Subir el contenido de este ZIP como fase5e, sin archivos de configuración
privada, claves, .node compilado, logs ni datos.

Crear .github/workflows/sentinel-runtime-5e.yml en main con el contenido:

    cat ~/sentinel-phase5e/ci/sentinel-runtime-5e.yml

Ejecutar manualmente en Actions y esperar verde. El workflow prueba
workerd local con dos clientes independientes, DO SQLite, R2 local
y empaquetado dry-run; no despliega ni necesita tokens Cloudflare.
Si queda rojo, NO desplegar.

### 3. Worker nuevo (solo después de CI verde)

Reutilizar la cuenta y el bucket piloto ya presentes. No crear buckets.
Nombre: disconnection-sentinel-5e-pilot
Repo: Disconnection1/disconnection-sentinel-ci · rama main
Raíz: fase5e/coordinator
Compilación vacía · implementación npx wrangler deploy
Token de despliegue separado; vistas previas desactivadas por config.
Vinculaciones: REPLICA_R2 = disconnection-sentinel-sync-pilot;
SENTINEL = Sentinel5e. PILOT_MODE=disabled por defecto.
Prefijo exclusivo dc-sentinel-5e-pilot-v1/. No se modifican 5D ni los
otros Workers, ni el bucket de respaldos. Cerrar 5D si sigue habilitado.
Verificar que la cuenta sea la misma que posee ese bucket.
No activar un plan de pago.

### 4. Preparar los dos equipos

Necesitas una VM Linux Oracle existente con SSH operativo y confiable,
Node 24 y clang o cc, unzip; no crear una VM de pago. El rol Oracle no
requiere API de OCI, ni SSH root. Se verifica la plataforma Linux;
Termux debe ser Android nativo, no proot. No se acredita hardware/OCI
criptográficamente: el operador debe usar realmente los dos equipos.

Termux (sustituir URL si tu subdominio es distinto):
    
    cd ~/sentinel-phase5e
    node piloto.mjs preflight
    node piloto.mjs configurar https://disconnection-sentinel-5e-pilot.axyro.workers.dev
    node piloto.mjs secreto

Copiar JSON completo como secreto PILOT_KEYS en el Worker nuevo.
Cambiar PILOT_MODE a synthetic y guardar/implementar. No enviar el JSON
al chat ni guardarlo en Git. Solo las claves públicas y dos tokens
sintéticos se configuran en el Worker; la clave maestra de cifrado
queda en los archivos privados de ambos nodos. El archivo privado
de Oracle contiene el token Oracle y la clave maestra, NO el token Termux.
La configuración privada de Termux contiene su propio token.
El archivo administrador worker-secret.json contiene ambos tokens,
por eso no debe enviarse a Oracle. Ningún archivo privado entra en el ZIP.

Transferir el ZIP y el archivo Oracle a tu VM exclusivamente por SSH/SCP
con host autenticado. Primero comprobar la huella de SSH mediante un
medio confiable. No desactivar validación de host, no copiar a Drive,
Git, chat, descargas compartidas ni enlaces públicos.

En Termux:

    read -r -p "Usuario@IP de tu VM Oracle: " ORACLE_SSH
    ssh "$ORACLE_SSH" 'umask 077; mkdir "$HOME/.sentinel-5e-import"'

Si mkdir falla porque existe, detener el paso y comprobar su contenido;
no sobreescribir configuración previa. Si es nueva:

    scp "$HOME/storage/downloads/DISCONNECTION_Sentinel_Fase5E.zip" "$ORACLE_SSH:.sentinel-5e-import/"
    scp "$HOME/.sentinel-5e-pilot/oracle-config.json" "$ORACLE_SSH:.sentinel-5e-import/"
    ssh "$ORACLE_SSH"

Si tu llave SSH requiere -i, usar la opción que ya utilizas con ssh/scp.
No compartir la clave SSH ni el token. En la sesión Oracle:

    cd ~
    chmod 600 ~/.sentinel-5e-import/oracle-config.json
    unzip -o ~/.sentinel-5e-import/DISCONNECTION_Sentinel_Fase5E.zip
    cd ~/sentinel-phase5e
    node -v
    node supervision/compilar.mjs
    node piloto.mjs preflight
    node piloto.mjs importar "$HOME/.sentinel-5e-import/oracle-config.json"
    node piloto.mjs estado

Node debe ser v24.x. Si no hay Node 24, clang/cc o unzip, detener y
preparar el runtime según la distribución. No instalar desde URLs
desconocidas. Después de importar correctamente se puede retirar
manualmente la copia de transferencia privada de Oracle usando
rm -- "$HOME/.sentinel-5e-import/oracle-config.json".
Conservar la configuración privada activa de cada nodo.

Abrir en Termux una sesión LOCAL (no dentro de SSH), y ejecutar:

    cd ~/sentinel-phase5e
    node piloto.mjs estado

Ambos deben mostrar época 0, dueño ninguno, 0 objetos. Si el reloj del
host está desplazado, corregir la hora automáticamente antes de probar.
No forzar el reloj para que acepte una concesión.

### 5. Campaña entre los dos equipos independientes

Mantener ambas terminales abiertas con conexión estable. En Termux
local, ejecutar primero:

    node piloto.mjs probar

Deberá imprimir TERMUX · identidad inscrita · esperando Oracle.
Dentro de los siguientes 2 minutos, en la sesión SSH de Oracle:

    cd ~/sentinel-phase5e
    node piloto.mjs probar

Ambos se coordinan sin comandos adicionales. Oracle inicia el proceso
sintético primario, Termux comprueba que el permiso concurrente es
rechazado, Oracle publica y detiene al hijo del watchdog, Termux verifica
esa prueba antes de recuperar, modifica una fila sintética, prueba la
exclusión en sentido contrario y devuelve los datos. Oracle recupera
en una nueva instancia y detiene el último proceso. Los permisos de
prueba nunca incluyen botStartAuthorized=true.

Se esperan:
- SENTINEL 5E · NODO TERMUX OK · PRODUCCIÓN NO ACCEDIDA
- SENTINEL 5E · NODO ORACLE OK · PRODUCCIÓN NO ACCEDIDA
- Época 3, dueño ninguno, 2 filas y 35 archivos de sesión sintéticos.
- 4 objetos (dos DB y dos pares pequeños), cerca de 11 KiB. La prueba
  local completa de tamaño real usa los 8 objetos y unos 32 MiB.

Ejecutar cada comando probar una vez. Si hay fallo, detener el ensayo
con Ctrl+C si sigue en curso, conservar recibos privados y marca de
intento; no volver a ejecutar, borrar archivos o regenerar credenciales
a ciegas. Consultar estado en ambos, si el cliente no está bloqueado,
y enviar solo logs sin secretos. Sin una parada firmada, el permiso
puede quedar bloqueado deliberadamente. Si se perdió la VM, el piloto
NO autoriza el otro nodo por un simple vencimiento ni simula terminación.
Al completar ambos, establecer PILOT_MODE=disabled en Cloudflare.

### Límites y pendientes

- Nueva campaña de una sola ejecución. Máximo 40 MiB reservados,
  16 objetos, 32 intentos PUT, 64 lecturas, 512 RPC autenticados de
  aplicación, 240 llamadas de cliente por nodo, dos pares.
  No son límites globales de facturación ni del tráfico del Worker.
- Autoridad única persistente, claves de watchdog por instancia,
  concesiones de 120 s, renovación a 30 s y margen de 15 s. Los
  watchdogs de cada cliente controlan solo sus propios hijos de
  ensayo. En caso de incertidumbre se detienen; no queda una tarea
  eterna de fondo. El estado "running" es el reporte autenticado
  del cliente tras observar al dummy, no un certificado del hardware.
- La barrera candidata de producción NO está integrada y NO
  autoriza lanzar DISCONNECTION. No se ha revisado el árbol de
  subprocesos, todas las entradas de arranque, PM2 ni el arranque
  del sistema. No se instala el guard en index.js. Antes del cambio
  real se requiere diseño de parada aislada (incluidos descendientes),
  desactivar vías de resurrección no supervisadas, verificación
  de sesión real y una migración manual con copia restaurada.
- Esta campaña prueba transferencias planificadas; el test de corte
  de red demuestra no transferencia sin parada, no failover autónomo
  después de pérdida de VM. La prueba independiente de terminación OCI
  y la autorización real de arranque siguen pendientes. No se garantiza
  pérdida cero ni continuidad 24/7.
- Las cuotas de Cloudflare se comparten entre recursos de la cuenta;
  mantener los planes gratuitos y revisar consumo. No activar pagos.
