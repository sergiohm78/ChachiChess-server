package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	firebase "firebase.google.com/go/v4"
	"firebase.google.com/go/v4/messaging"
	"github.com/gorilla/websocket"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/notnil/chess"
	"google.golang.org/api/option"
)

type Game struct {
	Code    string
	Game    *chess.Game
	Clients map[*websocket.Conn]bool
	Mu      sync.Mutex

	// Datos añadidos para poder reanudar partidas.
	Blancas     string      // jugadorId del jugador de blancas
	Negras      string      // jugadorId del jugador de negras
	Movimientos []string    // historial de movimientos en formato UCI (e2e4, g1f3...)
	Terminada   bool        // true cuando hay jaque mate, tablas o abandono
	Resultado   string      // "Jaque mate", "Tablas" o "Abandono"
	Abandona    chess.Color // color del jugador que abandonó
	EnJaque     bool        // true si el jugador que tiene el turno está en jaque

	// Identificadores de notificaciones (Firebase) de cada jugador.
	TokenBlancas string
	TokenNegras  string

	// Nombres de usuario de los jugadores (partidas creadas por invitación).
	NombreBlancas string
	NombreNegras  string
}

var games = struct {
	sync.RWMutex
	m map[string]*Game
}{
	m: make(map[string]*Game),
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

// Letras permitidas en el código de partida (sin I ni O, que se confunden con 1 y 0).
const letrasCodigo = "ABCDEFGHJKLMNPQRSTUVWXYZ"

// nombreValido comprueba el nombre de partida elegido por el jugador:
// de 3 a 14 caracteres, solo A-Z, 0-9, guion y guion bajo (ya en mayúsculas).
func nombreValido(n string) bool {
	if len(n) < 3 || len(n) > 14 {
		return false
	}

	for _, r := range n {
		if !(r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}

	return true
}

// code genera un código de partida: una letra y tres cifras (por ejemplo, F638).
func code() string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)

	letra := letrasCodigo[int(b[0])%len(letrasCodigo)]
	numero := (int(b[1])<<8 | int(b[2])) % 1000

	return fmt.Sprintf("%c%03d", letra, numero)
}

// db es nil si no hay DATABASE_URL (en ese caso solo se usa la memoria).
var db *sql.DB

// limpiarURL quita parámetros de la cadena de Neon que el controlador no necesita.
func limpiarURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}

	q := u.Query()
	q.Del("channel_binding")
	u.RawQuery = q.Encode()

	return u.String()
}

func iniciarBD(cadena string) error {
	var err error

	db, err = sql.Open("pgx", limpiarURL(cadena))
	if err != nil {
		return err
	}

	// Neon suspende el cálculo tras 5 minutos sin uso: se cierran antes
	// las conexiones inactivas para no reutilizar una que ya no sirve.
	db.SetConnMaxIdleTime(3 * time.Minute)
	db.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err = db.PingContext(ctx); err != nil {
		return err
	}

	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS partidas (
	codigo TEXT PRIMARY KEY,
	blancas TEXT NOT NULL DEFAULT '',
	negras TEXT NOT NULL DEFAULT '',
	movimientos TEXT NOT NULL DEFAULT '',
	terminada BOOLEAN NOT NULL DEFAULT FALSE,
	resultado TEXT NOT NULL DEFAULT '',
	abandona INTEGER NOT NULL DEFAULT 0,
	actualizada TIMESTAMPTZ NOT NULL DEFAULT now()
)`)
	if err != nil {
		return err
	}

	for _, columna := range []string{"token_blancas", "token_negras", "nombre_blancas", "nombre_negras"} {
		_, err = db.ExecContext(
			ctx,
			"ALTER TABLE partidas ADD COLUMN IF NOT EXISTS "+columna+" TEXT NOT NULL DEFAULT ''",
		)
		if err != nil {
			return err
		}
	}

	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS usuarios (
	nombre TEXT PRIMARY KEY,
	clave_hash TEXT NOT NULL,
	token TEXT NOT NULL DEFAULT '',
	creado TIMESTAMPTZ NOT NULL DEFAULT now()
)`)
	if err != nil {
		return err
	}

	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS invitaciones (
	id BIGSERIAL PRIMARY KEY,
	de TEXT NOT NULL,
	para TEXT NOT NULL,
	estado TEXT NOT NULL DEFAULT 'pendiente',
	codigo TEXT NOT NULL DEFAULT '',
	color_de TEXT NOT NULL DEFAULT '',
	id_de TEXT NOT NULL DEFAULT '',
	entregada BOOLEAN NOT NULL DEFAULT FALSE,
	creada TIMESTAMPTZ NOT NULL DEFAULT now()
)`)
	if err != nil {
		return err
	}

	return nil
}

// guardarPartida escribe el estado de la partida en la base de datos.
// Debe llamarse con g.Mu bloqueado (o antes de publicar la partida),
// para que los guardados de una misma partida se hagan en orden.
// Si falla, se reintenta una vez.
func guardarPartida(g *Game) {
	if db == nil {
		return
	}

	var err error

	for intento := 1; intento <= 2; intento++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)

		_, err = db.ExecContext(ctx, `INSERT INTO partidas
	(codigo, blancas, negras, movimientos, terminada, resultado, abandona, token_blancas, token_negras, nombre_blancas, nombre_negras, actualizada)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now())
ON CONFLICT (codigo) DO UPDATE SET
	blancas = EXCLUDED.blancas,
	negras = EXCLUDED.negras,
	movimientos = EXCLUDED.movimientos,
	terminada = EXCLUDED.terminada,
	resultado = EXCLUDED.resultado,
	abandona = EXCLUDED.abandona,
	token_blancas = EXCLUDED.token_blancas,
	token_negras = EXCLUDED.token_negras,
	nombre_blancas = EXCLUDED.nombre_blancas,
	nombre_negras = EXCLUDED.nombre_negras,
	actualizada = now()`,
			g.Code,
			g.Blancas,
			g.Negras,
			strings.Join(g.Movimientos, ","),
			g.Terminada,
			g.Resultado,
			int(g.Abandona),
			g.TokenBlancas,
			g.TokenNegras,
			g.NombreBlancas,
			g.NombreNegras,
		)

		cancel()

		if err == nil {
			return
		}

		log.Printf("Error guardando partida %s (intento %d): %v", g.Code, intento, err)
	}
}

// Días que se conserva una partida terminada antes de borrarla.
// Así un jugador que cierre la app puede ver el resultado al volver.
const diasConservarTerminadas = 7

// Días que se conserva una partida en la que nadie ha movido ninguna pieza.
// Las partidas ya empezadas y sin terminar no se borran nunca.
const diasConservarSinMovimientos = 14

// borrarPartidas borra de la base de datos y de la memoria las partidas
// que cumplan la condición SQL indicada y devuelve cuántas ha borrado.
func borrarPartidas(condicion string, dias int) int {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rows, err := db.QueryContext(ctx, `DELETE FROM partidas
WHERE `+condicion+`
AND actualizada < now() - make_interval(days => $1::int)
RETURNING codigo`, dias)
	if err != nil {
		log.Printf("Error en la limpieza de partidas: %v", err)
		return 0
	}
	defer rows.Close()

	borradas := 0

	for rows.Next() {
		var codigo string

		if rows.Scan(&codigo) != nil {
			continue
		}

		games.Lock()
		delete(games.m, codigo)
		games.Unlock()

		borradas++
	}

	return borradas
}

// limpiarPartidas borra las partidas terminadas antiguas y las que
// se crearon y nunca se jugaron.
func limpiarPartidas() {
	if db == nil {
		return
	}

	terminadas := borrarPartidas("terminada = TRUE", diasConservarTerminadas)
	sinJugar := borrarPartidas("terminada = FALSE AND movimientos = ''", diasConservarSinMovimientos)

	log.Printf(
		"Limpieza: %d partidas terminadas y %d partidas sin jugar borradas",
		terminadas,
		sinJugar,
	)

	// Las invitaciones se borran a los 30 días, sea cual sea su estado.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err := db.ExecContext(ctx, `DELETE FROM invitaciones WHERE creada < now() - interval '30 days'`)
	if err != nil {
		log.Printf("Error limpiando invitaciones: %v", err)
	}
}

// hayJaque indica si el último movimiento de la lista da jaque.
func hayJaque(movimientos []string) bool {
	if len(movimientos) == 0 {
		return false
	}

	partida := chess.NewGame()

	for _, uci := range movimientos[:len(movimientos)-1] {
		if !jugarUCI(partida, uci) {
			return false
		}
	}

	ultimo := movimientos[len(movimientos)-1]

	for _, candidato := range partida.ValidMoves() {
		if candidato.String() == ultimo {
			notacion := chess.AlgebraicNotation{}.Encode(
				partida.Position(),
				candidato,
			)

			return strings.HasSuffix(notacion, "+")
		}
	}

	return false
}

// clienteFCM es nil si no hay FIREBASE_CREDENTIALS (no se envían notificaciones).
var clienteFCM *messaging.Client

func iniciarFirebase(credenciales string) error {
	ctx := context.Background()

	app, err := firebase.NewApp(ctx, nil, option.WithCredentialsJSON([]byte(credenciales)))
	if err != nil {
		return err
	}

	clienteFCM, err = app.Messaging(ctx)

	return err
}

// borrarToken elimina un token que Firebase ha dado por inválido.
func borrarToken(codigo string, color chess.Color, token string) {
	games.RLock()
	g := games.m[codigo]
	games.RUnlock()

	if g == nil {
		return
	}

	g.Mu.Lock()
	defer g.Mu.Unlock()

	if color == chess.White && g.TokenBlancas == token {
		g.TokenBlancas = ""
		guardarPartida(g)
	}

	if color == chess.Black && g.TokenNegras == token {
		g.TokenNegras = ""
		guardarPartida(g)
	}
}

// enviarAviso manda una notificación al móvil del jugador indicado.
// Se envía en segundo plano para no retrasar la partida.
// Si la app está abierta en ese móvil, Android no muestra el aviso.
func enviarAviso(g *Game, color chess.Color, texto string) {
	if clienteFCM == nil {
		return
	}

	token := g.TokenBlancas
	if color == chess.Black {
		token = g.TokenNegras
	}

	if token == "" {
		return
	}

	// Título: "Partida con RIVAL" si se conoce su nombre; si no, el código.
	titulo := "ChachiChess · " + g.Code
	rival := g.NombreNegras

	if color == chess.Black {
		rival = g.NombreBlancas
	}

	if rival != "" {
		titulo = "Partida con " + rival
	}

	go func(codigo string, color chess.Color, token string) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		_, err := clienteFCM.Send(ctx, &messaging.Message{
			Token: token,
			Notification: &messaging.Notification{
				Title: titulo,
				Body:  texto,
			},
			Data: map[string]string{
				"codigo": codigo,
			},
			Android: &messaging.AndroidConfig{
				Priority: "high",
				Notification: &messaging.AndroidNotification{
					ChannelID:   "turnos_v2",
					Sound:       "aviso_turno",
					Tag:         codigo,
					ClickAction: "com.example.chachichess.ABRIR_PARTIDA",
				},
			},
		})
		if err != nil {
			log.Printf("Error enviando notificación (%s): %v", codigo, err)

			if messaging.IsUnregistered(err) {
				borrarToken(codigo, color, token)
			}
		}
	}(g.Code, color, token)
}

// jugarUCI aplica un movimiento UCI a una partida si es legal.
func jugarUCI(partida *chess.Game, uci string) bool {
	for _, candidato := range partida.ValidMoves() {
		if candidato.String() == uci {
			return partida.Move(candidato) == nil
		}
	}

	return false
}

// cargarPartidas recupera todas las partidas guardadas al arrancar,
// rehaciendo cada una a partir de su historial de movimientos.
func cargarPartidas() error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rows, err := db.QueryContext(ctx, `SELECT codigo, blancas, negras, movimientos, terminada, resultado, abandona, token_blancas, token_negras, nombre_blancas, nombre_negras FROM partidas`)
	if err != nil {
		return err
	}
	defer rows.Close()

	total := 0

	for rows.Next() {
		var codigo, blancas, negras, movimientos, resultado, tokenBlancas, tokenNegras, nombreBlancas, nombreNegras string
		var terminada bool
		var abandona int

		err = rows.Scan(&codigo, &blancas, &negras, &movimientos, &terminada, &resultado, &abandona, &tokenBlancas, &tokenNegras, &nombreBlancas, &nombreNegras)
		if err != nil {
			return err
		}

		partida := chess.NewGame()
		aplicados := []string{}

		if movimientos != "" {
			for _, uci := range strings.Split(movimientos, ",") {
				if !jugarUCI(partida, uci) {
					log.Printf("Partida %s: movimiento %s no se pudo rehacer", codigo, uci)
					break
				}

				aplicados = append(aplicados, uci)
			}
		}

		games.Lock()
		games.m[codigo] = &Game{
			Code:        codigo,
			Game:        partida,
			Clients:     make(map[*websocket.Conn]bool),
			Blancas:     blancas,
			Negras:      negras,
			Movimientos: aplicados,
			Terminada:   terminada,
			Resultado:   resultado,
			Abandona:    chess.Color(abandona),
			EnJaque:     !terminada && hayJaque(aplicados),

			TokenBlancas: tokenBlancas,
			TokenNegras:  tokenNegras,

			NombreBlancas: nombreBlancas,
			NombreNegras:  nombreNegras,
		}
		games.Unlock()

		total++
	}

	log.Printf("Partidas recuperadas de la base de datos: %d", total)

	return rows.Err()
}

func main() {
	cadena := os.Getenv("DATABASE_URL")

	if cadena == "" {
		log.Println("AVISO: no hay DATABASE_URL; las partidas solo se guardan en memoria")
	} else {
		if err := iniciarBD(cadena); err != nil {
			log.Fatalf("No se pudo conectar con la base de datos: %v", err)
		}

		if err := cargarPartidas(); err != nil {
			log.Fatalf("No se pudieron cargar las partidas: %v", err)
		}

		// Limpieza al arrancar y después cada 6 horas.
		go func() {
			limpiarPartidas()

			for range time.Tick(6 * time.Hour) {
				limpiarPartidas()
			}
		}()
	}

	credenciales := os.Getenv("FIREBASE_CREDENTIALS")

	if credenciales == "" {
		log.Println("AVISO: no hay FIREBASE_CREDENTIALS; no se enviarán notificaciones")
	} else if err := iniciarFirebase(credenciales); err != nil {
		log.Printf("Firebase no disponible, no se enviarán notificaciones: %v", err)
	} else {
		log.Println("Notificaciones Firebase activadas")
	}

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("Servidor de ajedrez activo"))
	})

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("OK"))
	})

	http.HandleFunc("/estado", estadoHandler)
	http.HandleFunc("/usuarios/registro", registroHandler)
	http.HandleFunc("/usuarios/buscar", buscarUsuarioHandler)
	http.HandleFunc("/usuarios/token", tokenUsuarioHandler)
	http.HandleFunc("/invitaciones/ofrecer", ofrecerHandler)
	http.HandleFunc("/invitaciones/pendientes", pendientesHandler)
	http.HandleFunc("/invitaciones/responder", responderHandler)
	http.HandleFunc("/invitaciones/entregada", entregadaHandler)
	http.HandleFunc("/game", gameHandler)
	http.HandleFunc("/game/", gameHandler)

	puerto := os.Getenv("PORT")

	if puerto == "" {
		puerto = "8080"
	}

	log.Printf("Servidor escuchando en :%s", puerto)
	log.Fatal(http.ListenAndServe(":"+puerto, nil))
}

func movimientoUCI(mensaje string) (string, error) {
	partes := strings.Split(mensaje, "-")

	if len(partes) != 2 && len(partes) != 3 {
		return "", fmt.Errorf("movimiento incorrecto")
	}

	origen := strings.Split(partes[0], ",")
	destino := strings.Split(partes[1], ",")

	if len(origen) != 2 || len(destino) != 2 {
		return "", fmt.Errorf("coordenadas incorrectas")
	}

	filaOrigen, err1 := strconv.Atoi(origen[0])
	columnaOrigen, err2 := strconv.Atoi(origen[1])
	filaDestino, err3 := strconv.Atoi(destino[0])
	columnaDestino, err4 := strconv.Atoi(destino[1])

	if err1 != nil || err2 != nil || err3 != nil || err4 != nil {
		return "", fmt.Errorf("coordenadas no numéricas")
	}

	if filaOrigen < 0 || filaOrigen > 7 ||
		filaDestino < 0 || filaDestino > 7 ||
		columnaOrigen < 0 || columnaOrigen > 7 ||
		columnaDestino < 0 || columnaDestino > 7 {
		return "", fmt.Errorf("casilla incorrecta")
	}

	origenUCI := string(rune('a'+columnaOrigen)) +
		strconv.Itoa(8-filaOrigen)

	destinoUCI := string(rune('a'+columnaDestino)) +
		strconv.Itoa(8-filaDestino)

	resultado := origenUCI + destinoUCI

	// Tercer campo opcional: pieza de coronación (q, r, b, n).
	if len(partes) == 3 {
		switch partes[2] {
		case "q", "r", "b", "n":
			resultado += partes[2]
		default:
			return "", fmt.Errorf("pieza de coronación incorrecta")
		}
	}

	return resultado, nil
}

// nombreColor devuelve "white" o "black", que es lo que entiende la app.
func nombreColor(c chess.Color) string {
	if c == chess.White {
		return "white"
	}
	return "black"
}

// snapshotPartida construye el mensaje de estado completo:
// ESTADO|COLOR|FEN|MOVIMIENTOS
// La FEN contiene la posición y de quién es el turno.
// Debe llamarse con g.Mu bloqueado.
func snapshotPartida(g *Game, color chess.Color) string {
	return "ESTADO|" + nombreColor(color) + "|" + g.Game.FEN() + "|" +
		strings.Join(g.Movimientos, ",")
}

// textoResultado devuelve el texto del resultado para un jugador concreto.
// Debe llamarse con g.Mu bloqueado.
func textoResultado(g *Game, color chess.Color) string {
	if g.Resultado == "Abandono" {
		if g.Abandona == color {
			return "Has abandonado"
		}
		return "Victoria por abandono"
	}
	return g.Resultado
}

// ---------------- Usuarios ----------------

type peticionUsuario struct {
	Usuario string `json:"usuario"`
	Clave   string `json:"clave"`
	Nombre  string `json:"nombre"`
	Token   string `json:"token"`
	ID      int64  `json:"id"`
	Aceptar bool   `json:"aceptar"`
}

// limitador cuenta usos recientes para frenar abusos (registros y búsquedas).
var limitador = struct {
	sync.Mutex
	m map[string][]time.Time
}{
	m: make(map[string][]time.Time),
}

// permitido devuelve true si la clave no ha superado "max" usos en la ventana de tiempo.
func permitido(clave string, max int, ventana time.Duration) bool {
	limitador.Lock()
	defer limitador.Unlock()

	ahora := time.Now()
	recientes := []time.Time{}

	for _, t := range limitador.m[clave] {
		if ahora.Sub(t) < ventana {
			recientes = append(recientes, t)
		}
	}

	if len(recientes) >= max {
		limitador.m[clave] = recientes
		return false
	}

	limitador.m[clave] = append(recientes, ahora)

	return true
}

// hashClave guarda solo un resumen de la clave secreta del móvil.
func hashClave(clave string) string {
	h := sha256.Sum256([]byte(clave))
	return hex.EncodeToString(h[:])
}

// autenticar comprueba que el nombre y la clave secreta corresponden a un usuario.
func autenticar(ctx context.Context, nombre string, clave string) bool {
	if db == nil || nombre == "" || clave == "" {
		return false
	}

	var hash string

	err := db.QueryRowContext(
		ctx,
		`SELECT clave_hash FROM usuarios WHERE nombre = $1`,
		nombre,
	).Scan(&hash)
	if err != nil {
		return false
	}

	return subtle.ConstantTimeCompare([]byte(hash), []byte(hashClave(clave))) == 1
}

// leerPeticion lee el JSON de una petición de usuarios (nombres en mayúsculas).
func leerPeticion(w http.ResponseWriter, r *http.Request) (peticionUsuario, bool) {
	var p peticionUsuario

	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return p, false
	}

	if db == nil {
		http.Error(w, "base de datos no disponible", http.StatusServiceUnavailable)
		return p, false
	}

	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<14)).Decode(&p)
	if err != nil {
		http.Error(w, "petición incorrecta", http.StatusBadRequest)
		return p, false
	}

	p.Usuario = strings.ToUpper(strings.TrimSpace(p.Usuario))
	p.Nombre = strings.ToUpper(strings.TrimSpace(p.Nombre))

	return p, true
}

// registroHandler crea un usuario nuevo con su nombre y la clave secreta del móvil.
func registroHandler(w http.ResponseWriter, r *http.Request) {
	p, ok := leerPeticion(w, r)
	if !ok {
		return
	}

	if !nombreValido(p.Nombre) {
		http.Error(w, "nombre no válido", http.StatusBadRequest)
		return
	}

	if len(p.Clave) < 16 || len(p.Clave) > 100 {
		http.Error(w, "clave no válida", http.StatusBadRequest)
		return
	}

	if !permitido("registro", 60, time.Hour) {
		http.Error(w, "demasiados registros, inténtalo más tarde", http.StatusTooManyRequests)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	res, err := db.ExecContext(
		ctx,
		`INSERT INTO usuarios (nombre, clave_hash) VALUES ($1, $2) ON CONFLICT (nombre) DO NOTHING`,
		p.Nombre,
		hashClave(p.Clave),
	)
	if err != nil {
		log.Printf("Error registrando usuario: %v", err)
		http.Error(w, "error del servidor", http.StatusInternalServerError)
		return
	}

	filas, _ := res.RowsAffected()

	// Si el nombre ya existe, solo es válido si es el mismo usuario reintentando.
	if filas == 0 && !autenticar(ctx, p.Nombre, p.Clave) {
		http.Error(w, "ese nombre ya está en uso", http.StatusConflict)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"nombre": p.Nombre})
}

// buscarUsuarioHandler busca un usuario por su nombre EXACTO.
// Nunca devuelve listas ni nombres parecidos.
func buscarUsuarioHandler(w http.ResponseWriter, r *http.Request) {
	p, ok := leerPeticion(w, r)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	if !autenticar(ctx, p.Usuario, p.Clave) {
		http.Error(w, "usuario no válido", http.StatusUnauthorized)
		return
	}

	if !permitido("buscar:"+p.Usuario, 10, time.Minute) {
		http.Error(w, "demasiadas búsquedas, espera un minuto", http.StatusTooManyRequests)
		return
	}

	respuesta := map[string]any{
		"encontrado": false,
		"nombre":     "",
		"eresTu":     false,
	}

	if nombreValido(p.Nombre) {
		var existe bool

		err := db.QueryRowContext(
			ctx,
			`SELECT EXISTS (SELECT 1 FROM usuarios WHERE nombre = $1)`,
			p.Nombre,
		).Scan(&existe)
		if err != nil {
			log.Printf("Error buscando usuario: %v", err)
			http.Error(w, "error del servidor", http.StatusInternalServerError)
			return
		}

		if existe {
			respuesta["encontrado"] = true
			respuesta["nombre"] = p.Nombre
			respuesta["eresTu"] = p.Nombre == p.Usuario
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(respuesta)
}

// tokenUsuarioHandler guarda el identificador de notificaciones del móvil del usuario.
func tokenUsuarioHandler(w http.ResponseWriter, r *http.Request) {
	p, ok := leerPeticion(w, r)
	if !ok {
		return
	}

	if p.Token == "" || len(p.Token) > 4096 {
		http.Error(w, "token no válido", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	if !autenticar(ctx, p.Usuario, p.Clave) {
		http.Error(w, "usuario no válido", http.StatusUnauthorized)
		return
	}

	_, err := db.ExecContext(
		ctx,
		`UPDATE usuarios SET token = $1 WHERE nombre = $2`,
		p.Token,
		p.Usuario,
	)
	if err != nil {
		log.Printf("Error guardando token de usuario: %v", err)
		http.Error(w, "error del servidor", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// ---------------- Invitaciones ----------------

// errorServidor registra un error interno y responde con un error 500.
func errorServidor(w http.ResponseWriter, err error) {
	log.Printf("Error del servidor: %v", err)
	http.Error(w, "error del servidor", http.StatusInternalServerError)
}

// idAleatorio genera un identificador aleatorio de jugador para una partida.
func idAleatorio() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)

	return hex.EncodeToString(b)
}

// enviarPushUsuario manda una notificación al móvil de un usuario.
// Se envía en segundo plano. Si no hay Firebase o token, no hace nada.
func enviarPushUsuario(nombre string, titulo string, texto string, tipo string) {
	if clienteFCM == nil || db == nil {
		return
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		var token string

		err := db.QueryRowContext(
			ctx,
			`SELECT token FROM usuarios WHERE nombre = $1`,
			nombre,
		).Scan(&token)
		if err != nil || token == "" {
			return
		}

		_, err = clienteFCM.Send(ctx, &messaging.Message{
			Token: token,
			Notification: &messaging.Notification{
				Title: titulo,
				Body:  texto,
			},
			Data: map[string]string{
				"tipo": tipo,
			},
			Android: &messaging.AndroidConfig{
				Priority: "high",
				Notification: &messaging.AndroidNotification{
					ChannelID:   "turnos_v2",
					Sound:       "aviso_turno",
					Tag:         tipo,
					ClickAction: "com.example.chachichess.ABRIR_PARTIDA",
				},
			},
		})
		if err != nil {
			log.Printf("Error enviando notificación a %s: %v", nombre, err)
		}
	}()
}

// ofrecerHandler crea una invitación de partida para otro jugador.
func ofrecerHandler(w http.ResponseWriter, r *http.Request) {
	p, ok := leerPeticion(w, r)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	if !autenticar(ctx, p.Usuario, p.Clave) {
		http.Error(w, "usuario no válido", http.StatusUnauthorized)
		return
	}

	if !permitido("ofrecer:"+p.Usuario, 10, time.Hour) {
		http.Error(w, "demasiadas invitaciones, inténtalo más tarde", http.StatusTooManyRequests)
		return
	}

	if !nombreValido(p.Nombre) || p.Nombre == p.Usuario {
		http.Error(w, "jugador no válido", http.StatusBadRequest)
		return
	}

	var existe bool

	err := db.QueryRowContext(
		ctx,
		`SELECT EXISTS (SELECT 1 FROM usuarios WHERE nombre = $1)`,
		p.Nombre,
	).Scan(&existe)
	if err != nil {
		errorServidor(w, err)
		return
	}

	if !existe {
		http.Error(w, "no existe ese jugador", http.StatusNotFound)
		return
	}

	// No se permite otra invitación si ya hay una pendiente entre los dos.
	var yaHay bool

	err = db.QueryRowContext(
		ctx,
		`SELECT EXISTS (SELECT 1 FROM invitaciones
WHERE estado = 'pendiente'
AND ((de = $1 AND para = $2) OR (de = $2 AND para = $1)))`,
		p.Usuario,
		p.Nombre,
	).Scan(&yaHay)
	if err != nil {
		errorServidor(w, err)
		return
	}

	if yaHay {
		http.Error(w, "ya hay una invitación pendiente", http.StatusConflict)
		return
	}

	var pendientes int

	err = db.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM invitaciones WHERE de = $1 AND estado = 'pendiente'`,
		p.Usuario,
	).Scan(&pendientes)
	if err != nil {
		errorServidor(w, err)
		return
	}

	if pendientes >= 10 {
		http.Error(w, "demasiadas invitaciones pendientes", http.StatusTooManyRequests)
		return
	}

	_, err = db.ExecContext(
		ctx,
		`INSERT INTO invitaciones (de, para) VALUES ($1, $2)`,
		p.Usuario,
		p.Nombre,
	)
	if err != nil {
		errorServidor(w, err)
		return
	}

	enviarPushUsuario(p.Nombre, "ChachiChess", p.Usuario+" te ofrece una partida", "invitacion")

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

// pendientesHandler devuelve las invitaciones recibidas pendientes y
// las enviadas que ya han sido aceptadas y aún no se han entregado.
func pendientesHandler(w http.ResponseWriter, r *http.Request) {
	p, ok := leerPeticion(w, r)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	if !autenticar(ctx, p.Usuario, p.Clave) {
		http.Error(w, "usuario no válido", http.StatusUnauthorized)
		return
	}

	recibidas := []map[string]any{}

	filas, err := db.QueryContext(
		ctx,
		`SELECT id, de FROM invitaciones WHERE para = $1 AND estado = 'pendiente' ORDER BY id`,
		p.Usuario,
	)
	if err != nil {
		errorServidor(w, err)
		return
	}

	for filas.Next() {
		var id int64
		var de string

		if filas.Scan(&id, &de) == nil {
			recibidas = append(recibidas, map[string]any{"id": id, "de": de})
		}
	}

	filas.Close()

	aceptadas := []map[string]any{}

	filas2, err := db.QueryContext(
		ctx,
		`SELECT id, para, codigo, color_de, id_de FROM invitaciones
WHERE de = $1 AND estado = 'aceptada' AND entregada = FALSE AND codigo <> ''
ORDER BY id`,
		p.Usuario,
	)
	if err != nil {
		errorServidor(w, err)
		return
	}

	for filas2.Next() {
		var id int64
		var para, codigo, colorDe, idDe string

		if filas2.Scan(&id, &para, &codigo, &colorDe, &idDe) == nil {
			aceptadas = append(aceptadas, map[string]any{
				"id":        id,
				"rival":     para,
				"codigo":    codigo,
				"color":     colorDe,
				"jugadorId": idDe,
			})
		}
	}

	filas2.Close()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"recibidas": recibidas,
		"aceptadas": aceptadas,
	})
}

// responderHandler acepta o rechaza una invitación recibida.
// Al aceptar, crea la partida y sortea los colores.
func responderHandler(w http.ResponseWriter, r *http.Request) {
	p, ok := leerPeticion(w, r)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()

	if !autenticar(ctx, p.Usuario, p.Clave) {
		http.Error(w, "usuario no válido", http.StatusUnauthorized)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if !p.Aceptar {
		res, err := db.ExecContext(
			ctx,
			`UPDATE invitaciones SET estado = 'rechazada'
WHERE id = $1 AND para = $2 AND estado = 'pendiente'`,
			p.ID,
			p.Usuario,
		)
		if err != nil {
			errorServidor(w, err)
			return
		}

		filas, _ := res.RowsAffected()
		if filas == 0 {
			http.Error(w, "invitación no disponible", http.StatusNotFound)
			return
		}

		_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
		return
	}

	// Marcar como aceptada (solo una vez) y saber quién la ofreció.
	var de string

	err := db.QueryRowContext(
		ctx,
		`UPDATE invitaciones SET estado = 'aceptada'
WHERE id = $1 AND para = $2 AND estado = 'pendiente'
RETURNING de`,
		p.ID,
		p.Usuario,
	).Scan(&de)
	if err == sql.ErrNoRows {
		http.Error(w, "invitación no disponible", http.StatusNotFound)
		return
	}

	if err != nil {
		errorServidor(w, err)
		return
	}

	// Reparto aleatorio de colores.
	azar := make([]byte, 1)
	_, _ = rand.Read(azar)

	colorDe := chess.White
	colorPara := chess.Black

	if azar[0]&1 == 1 {
		colorDe = chess.Black
		colorPara = chess.White
	}

	idDe := idAleatorio()
	idPara := idAleatorio()

	var tokenDe, tokenPara string

	_ = db.QueryRowContext(ctx, `SELECT token FROM usuarios WHERE nombre = $1`, de).Scan(&tokenDe)
	_ = db.QueryRowContext(ctx, `SELECT token FROM usuarios WHERE nombre = $1`, p.Usuario).Scan(&tokenPara)

	// Crear la partida con un código libre.
	games.Lock()

	codigo := ""

	for intento := 0; intento < 1000; intento++ {
		candidato := code()

		if games.m[candidato] == nil {
			codigo = candidato
			break
		}
	}

	if codigo == "" {
		games.Unlock()
		http.Error(w, "no hay códigos de partida libres", http.StatusServiceUnavailable)
		return
	}

	g := &Game{
		Code:    codigo,
		Game:    chess.NewGame(),
		Clients: make(map[*websocket.Conn]bool),
	}

	if colorDe == chess.White {
		g.Blancas, g.NombreBlancas, g.TokenBlancas = idDe, de, tokenDe
		g.Negras, g.NombreNegras, g.TokenNegras = idPara, p.Usuario, tokenPara
	} else {
		g.Negras, g.NombreNegras, g.TokenNegras = idDe, de, tokenDe
		g.Blancas, g.NombreBlancas, g.TokenBlancas = idPara, p.Usuario, tokenPara
	}

	games.m[codigo] = g
	games.Unlock()

	g.Mu.Lock()
	guardarPartida(g)
	g.Mu.Unlock()

	_, err = db.ExecContext(
		ctx,
		`UPDATE invitaciones SET codigo = $1, color_de = $2, id_de = $3 WHERE id = $4`,
		codigo,
		nombreColor(colorDe),
		idDe,
		p.ID,
	)
	if err != nil {
		log.Printf("Error guardando datos de la invitación %d: %v", p.ID, err)
	}

	enviarPushUsuario(de, "ChachiChess", p.Usuario+" ha aceptado tu invitación", "aceptada")

	_ = json.NewEncoder(w).Encode(map[string]string{
		"codigo":    codigo,
		"color":     nombreColor(colorPara),
		"jugadorId": idPara,
		"rival":     de,
	})
}

// entregadaHandler marca como entregada una invitación aceptada,
// cuando el móvil que invitó ya ha guardado la partida.
func entregadaHandler(w http.ResponseWriter, r *http.Request) {
	p, ok := leerPeticion(w, r)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	if !autenticar(ctx, p.Usuario, p.Clave) {
		http.Error(w, "usuario no válido", http.StatusUnauthorized)
		return
	}

	_, err := db.ExecContext(
		ctx,
		`UPDATE invitaciones SET entregada = TRUE WHERE id = $1 AND de = $2`,
		p.ID,
		p.Usuario,
	)
	if err != nil {
		errorServidor(w, err)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

type consultaEstado struct {
	Codigo  string `json:"codigo"`
	Jugador string `json:"jugador"`
}

type respuestaEstado struct {
	Codigo         string `json:"codigo"`
	Existe         bool   `json:"existe"`
	TuTurno        bool   `json:"tuTurno"`
	Terminada      bool   `json:"terminada"`
	EsperandoRival bool   `json:"esperandoRival"`
}

// estadoHandler recibe una lista de partidas con el identificador del jugador
// y devuelve, para cada una, si existe y a quién le toca mover.
// Solo se dan datos de una partida si el identificador pertenece a uno de sus jugadores.
func estadoHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var consultas []consultaEstado

	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&consultas)
	if err != nil {
		http.Error(w, "petición incorrecta", http.StatusBadRequest)
		return
	}

	if len(consultas) > 100 {
		consultas = consultas[:100]
	}

	respuestas := make([]respuestaEstado, 0, len(consultas))

	for _, consulta := range consultas {
		codigo := strings.ToUpper(strings.TrimSpace(consulta.Codigo))
		respuesta := respuestaEstado{Codigo: consulta.Codigo}

		games.RLock()
		g := games.m[codigo]
		games.RUnlock()

		if g != nil && consulta.Jugador != "" {
			g.Mu.Lock()

			esJugador := false
			var color chess.Color

			switch consulta.Jugador {
			case g.Blancas:
				esJugador = true
				color = chess.White
			case g.Negras:
				esJugador = true
				color = chess.Black
			}

			if esJugador {
				respuesta.Existe = true
				respuesta.Terminada = g.Terminada
				respuesta.EsperandoRival = g.Blancas == "" || g.Negras == ""
				respuesta.TuTurno = g.Game.Position().Turn() == color
			}

			g.Mu.Unlock()
		}

		respuestas = append(respuestas, respuesta)
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(respuestas)
}

func gameHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		// Si el jugador elige nombre (?nombre=XXX) ese será el código de la partida.
		nombre := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("nombre")))

		if nombre != "" && !nombreValido(nombre) {
			http.Error(w, "nombre no válido", http.StatusBadRequest)
			return
		}

		games.Lock()

		c := ""

		if nombre != "" {
			if games.m[nombre] != nil {
				games.Unlock()
				http.Error(
					w,
					"ya existe una partida con ese nombre",
					http.StatusConflict,
				)
				return
			}

			c = nombre
		} else {
			// Sin nombre: código aleatorio libre (hay 24.000 combinaciones posibles).
			for intento := 0; intento < 1000; intento++ {
				candidato := code()

				if games.m[candidato] == nil {
					c = candidato
					break
				}
			}
		}

		if c == "" {
			games.Unlock()
			http.Error(
				w,
				"no hay códigos de partida libres",
				http.StatusServiceUnavailable,
			)
			return
		}

		nueva := &Game{
			Code:    c,
			Game:    chess.NewGame(),
			Clients: make(map[*websocket.Conn]bool),
		}

		games.m[c] = nueva
		games.Unlock()

		nueva.Mu.Lock()
		guardarPartida(nueva)
		nueva.Mu.Unlock()

		_ = json.NewEncoder(w).Encode(map[string]string{
			"code": c,
		})
		return
	}

	if r.Method != http.MethodGet {
		http.Error(
			w,
			"method not allowed",
			http.StatusMethodNotAllowed,
		)
		return
	}

	c := strings.ToUpper(
		strings.TrimPrefix(r.URL.Path, "/game/"),
	)

	games.RLock()
	g := games.m[c]
	games.RUnlock()

	if g == nil {
		http.Error(
			w,
			"partida no encontrada",
			http.StatusNotFound,
		)
		return
	}

	jugadorID := strings.TrimSpace(r.URL.Query().Get("jugador"))
	if jugadorID == "" {
		http.Error(
			w,
			"falta el identificador del jugador",
			http.StatusBadRequest,
		)
		return
	}

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	// Identificar al jugador: si ya es uno de los dos, recupera su color;
	// si no, ocupa el primer hueco libre; si no hay hueco, se rechaza.
	g.Mu.Lock()

	var miColor chess.Color
	nuevoJugador := false

	switch {
	case jugadorID == g.Blancas:
		miColor = chess.White
	case jugadorID == g.Negras:
		miColor = chess.Black
	case g.Blancas == "":
		g.Blancas = jugadorID
		miColor = chess.White
		nuevoJugador = true
	case g.Negras == "":
		g.Negras = jugadorID
		miColor = chess.Black
		nuevoJugador = true
	default:
		g.Mu.Unlock()
		_ = ws.WriteMessage(
			websocket.TextMessage,
			[]byte("RECHAZADO:La partida ya tiene dos jugadores"),
		)
		_ = ws.Close()
		return
	}

	g.Clients[ws] = true

	// Estado completo de la partida para este jugador.
	_ = ws.WriteMessage(
		websocket.TextMessage,
		[]byte(snapshotPartida(g, miColor)),
	)

	if g.Terminada {
		_ = ws.WriteMessage(
			websocket.TextMessage,
			[]byte("RESULTADO:"+textoResultado(g, miColor)),
		)
	}

	if g.EnJaque && !g.Terminada {
		_ = ws.WriteMessage(
			websocket.TextMessage,
			[]byte("ESTADO:Jaque"),
		)
	}

	if nuevoJugador {
		guardarPartida(g)
	}

	g.Mu.Unlock()

	log.Printf(
		"Jugador conectado a %s como %s",
		g.Code,
		nombreColor(miColor),
	)

	defer func() {
		g.Mu.Lock()
		delete(g.Clients, ws)
		g.Mu.Unlock()
		_ = ws.Close()
	}()

	for {
		_, mensaje, err := ws.ReadMessage()
		if err != nil {
			return
		}

		// El móvil envía su identificador de notificaciones (no se escribe en el log).
		if strings.HasPrefix(string(mensaje), "TOKEN|") {
			token := strings.TrimSpace(strings.TrimPrefix(string(mensaje), "TOKEN|"))

			g.Mu.Lock()

			if token != "" {
				if miColor == chess.White && g.TokenBlancas != token {
					g.TokenBlancas = token
					guardarPartida(g)
				} else if miColor == chess.Black && g.TokenNegras != token {
					g.TokenNegras = token
					guardarPartida(g)
				}
			}

			g.Mu.Unlock()
			continue
		}

		log.Printf(
			"Mensaje recibido: %s",
			string(mensaje),
		)

		if string(mensaje) == "ABANDONAR" {
			g.Mu.Lock()

			if !g.Terminada {
				g.Terminada = true
				g.Resultado = "Abandono"
				g.Abandona = miColor

				for cliente := range g.Clients {
					if cliente == ws {
						_ = cliente.WriteMessage(
							websocket.TextMessage,
							[]byte("RESULTADO:Has abandonado"),
						)
					} else {
						_ = cliente.WriteMessage(
							websocket.TextMessage,
							[]byte("RESULTADO:Victoria por abandono"),
						)
					}
				}

				rival := chess.White
				if miColor == chess.White {
					rival = chess.Black
				}

				enviarAviso(g, rival, "Tu rival ha abandonado: has ganado")

				guardarPartida(g)
			}

			g.Mu.Unlock()
			continue
		}

		uci, err := movimientoUCI(string(mensaje))
		if err != nil {
			log.Printf(
				"Movimiento incorrecto: %v",
				err,
			)

			g.Mu.Lock()
			_ = ws.WriteMessage(
				websocket.TextMessage,
				[]byte("ERROR:Movimiento no permitido"),
			)
			g.Mu.Unlock()
			continue
		}

		g.Mu.Lock()

		if g.Terminada {
			_ = ws.WriteMessage(
				websocket.TextMessage,
				[]byte("ERROR:La partida ha terminado"),
			)

			g.Mu.Unlock()
			continue
		}

		if g.Game.Position().Turn() != miColor {
			_ = ws.WriteMessage(
				websocket.TextMessage,
				[]byte("ERROR:No es tu turno"),
			)

			g.Mu.Unlock()
			continue
		}

		var movimiento *chess.Move

		for _, candidato := range g.Game.ValidMoves() {
			if candidato.String() == uci {
				movimiento = candidato
				break
			}
		}

		if movimiento == nil {
			log.Printf(
				"Movimiento rechazado (%s): movimiento no válido",
				uci,
			)

			textoError := "ERROR:Movimiento no permitido"
			if g.EnJaque {
				textoError = "ERROR:Estás en jaque: protege a tu rey"
			}

			_ = ws.WriteMessage(
				websocket.TextMessage,
				[]byte(textoError),
			)

			g.Mu.Unlock()
			continue
		}

		posicionAnterior := g.Game.Position()

		err = g.Game.Move(movimiento)

		if err != nil {
			log.Printf(
				"Movimiento rechazado (%s): %v",
				uci,
				err,
			)

			_ = ws.WriteMessage(
				websocket.TextMessage,
				[]byte("ERROR:Movimiento no permitido"),
			)

			g.Mu.Unlock()
			continue
		}

		g.Movimientos = append(g.Movimientos, uci)

		notacion := chess.AlgebraicNotation{}.Encode(
			posicionAnterior,
			movimiento,
		)

		log.Printf(
			"Movimiento aceptado: %s",
			uci,
		)

		log.Printf(
			"Notación: %s",
			notacion,
		)

		var mensajeEstado string

		switch {
		case g.Game.Method() == chess.Checkmate:
			mensajeEstado = "RESULTADO:Jaque mate"
			g.Terminada = true
			g.Resultado = "Jaque mate"

		case g.Game.Method() == chess.Stalemate:
			mensajeEstado = "RESULTADO:Tablas"
			g.Terminada = true
			g.Resultado = "Tablas"

		case strings.HasSuffix(notacion, "+"):
			mensajeEstado = "ESTADO:Jaque"
		}

		g.EnJaque = !g.Terminada && strings.HasSuffix(notacion, "+")

		for cliente := range g.Clients {
			_ = cliente.WriteMessage(
				websocket.TextMessage,
				mensaje,
			)
		}

		// Posición completa tras el movimiento (corrige enroque, captura al paso y coronación).
		for cliente := range g.Clients {
			_ = cliente.WriteMessage(
				websocket.TextMessage,
				[]byte("TABLERO|"+g.Game.FEN()),
			)
		}

		// El aviso de jaque o el resultado van después del movimiento.
		if mensajeEstado != "" {
			for cliente := range g.Clients {
				_ = cliente.WriteMessage(
					websocket.TextMessage,
					[]byte(mensajeEstado),
				)
			}
		}

		// Notificación al móvil del jugador al que le toca (o al afectado por el resultado).
		siguiente := g.Game.Position().Turn()

		switch {
		case g.Resultado == "Jaque mate":
			enviarAviso(g, siguiente, "Jaque mate: has perdido la partida")
		case g.Resultado == "Tablas":
			enviarAviso(g, chess.White, "Tablas")
			enviarAviso(g, chess.Black, "Tablas")
		case !g.Terminada && g.EnJaque:
			enviarAviso(g, siguiente, "¡Estás en jaque! Es tu turno")
		case !g.Terminada:
			enviarAviso(g, siguiente, "Es tu turno")
		}

		// Se guarda después de enviar el movimiento, para no retrasar al rival.
		guardarPartida(g)

		g.Mu.Unlock()
	}
}
