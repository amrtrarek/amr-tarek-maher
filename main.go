package main

import (
	"bufio"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/compress"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/limiter"
	"github.com/gofiber/fiber/v2/middleware/logger"
	"github.com/gofiber/fiber/v2/middleware/recover"
	"github.com/gofiber/websocket/v2"
)

// ─── Types ────────────────────────────────────────────────────────────────────

type VideoInfo struct {
	Title         string          `json:"title"`
	Duration      int             `json:"duration"`
	Channel       string          `json:"channel"`
	ViewCount     int64           `json:"view_count"`
	Thumbnail     string          `json:"thumbnail"`
	Description   string          `json:"description"`
	Formats       []Format        `json:"formats"`
	Uploader      string          `json:"uploader"`
	UploadDate    string          `json:"upload_date"`
	IsPlaylist    bool            `json:"is_playlist"`
	PlaylistCount int             `json:"playlist_count"`
	Entries       []PlaylistEntry `json:"entries"`
}

type PlaylistEntry struct {
	Title    string `json:"title"`
	URL      string `json:"url"`
	Duration int    `json:"duration"`
}

type Format struct {
	FormatID   string `json:"format_id"`
	Resolution string `json:"resolution"`
	Ext        string `json:"ext"`
	Filesize   int64  `json:"filesize"`
}

type DownloadRequest struct {
	URL           string `json:"url"`
	Format        string `json:"format"`
	Quality       string `json:"quality"`
	FileName      string `json:"fileName"`
	Start         string `json:"start"`
	End           string `json:"end"`
	DownloadType  string `json:"downloadType"`  // single, playlist, selected
	SelectedItems []int  `json:"selectedItems"` // for playlist selection
}

type ProgressUpdate struct {
	ID          string  `json:"id"`
	Progress    float64 `json:"progress"`
	Status      string  `json:"status"`
	Speed       string  `json:"speed"`
	Size        string  `json:"size"`
	ETA         string  `json:"eta"`
	FileName    string  `json:"fileName"`
	Error       string  `json:"error,omitempty"`
	Completed   bool    `json:"completed"`
	CurrentItem int     `json:"currentItem"`
	TotalItems  int     `json:"totalItems"`
	IsPlaylist  bool    `json:"isPlaylist"`
}

type Download struct {
	ID          string    `json:"id"`
	URL         string    `json:"url"`
	FileName    string    `json:"fileName"`
	Status      string    `json:"status"`
	Progress    float64   `json:"progress"`
	Size        int64     `json:"size"`
	StartTime   time.Time `json:"startTime"`
	IsPlaylist  bool      `json:"isPlaylist"`
	CurrentItem int       `json:"currentItem"`
	TotalItems  int       `json:"totalItems"`
}

// ─── Globals ──────────────────────────────────────────────────────────────────

var (
	downloadDir    string
	clients        = make(map[*websocket.Conn]string)
	clientsMux     sync.RWMutex
	downloads      = make(map[string]*Download)
	downloadsMux   sync.RWMutex
	activeDownload = make(map[string]bool)
	activeMux      sync.Mutex
	downloadQueue  = make(chan DownloadRequest, 100)
	workerCount    = 3
)

// ─── Init ─────────────────────────────────────────────────────────────────────

func init() {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		log.Fatal("Cannot get home directory:", err)
	}

	switch runtime.GOOS {
	case "windows":
		downloadDir = filepath.Join(homeDir, "Downloads", "YouTubeDownloader")
	default:
		downloadDir = filepath.Join(homeDir, "Downloads", "YouTubeDownloader")
	}

	if err := os.MkdirAll(downloadDir, 0755); err != nil {
		log.Fatal("Cannot create download directory:", err)
	}

	log.Printf("Download directory: %s", downloadDir)

	for i := 0; i < workerCount; i++ {
		go downloadWorker(i)
	}
}

// ─── Main ─────────────────────────────────────────────────────────────────────

func main() {
	if !checkYtDlp() {
		log.Fatal("yt-dlp not found. Please install: pip install yt-dlp")
	}

	app := fiber.New(fiber.Config{
		ServerHeader: "YouTubeDownloader",
		BodyLimit:    50 * 1024 * 1024,
		ReadTimeout:  2 * time.Hour,
		WriteTimeout: 2 * time.Hour,
		IdleTimeout:  2 * time.Hour,
	})

	app.Use(recover.New())
	app.Use(logger.New(logger.Config{
		Format:     "[${time}] ${status} - ${method} ${path} (${latency})\n",
		TimeFormat: "15:04:05",
	}))
	app.Use(compress.New(compress.Config{Level: compress.LevelBestSpeed}))
	app.Use(cors.New(cors.Config{
		AllowOrigins: "*",
		AllowMethods: "GET,POST,DELETE",
		AllowHeaders: "Origin, Content-Type, Accept",
	}))
	app.Use(limiter.New(limiter.Config{
		Max:        100,
		Expiration: 1 * time.Minute,
	}))

	app.Get("/", serveHTML)
	app.Get("/ws", websocket.New(handleWebSocket))
	app.Post("/api/info", getVideoInfo)
	app.Post("/api/download", startDownload)
	app.Get("/api/downloads", listDownloads)
	app.Delete("/api/download/:id", cancelDownload)
	app.Get("/api/health", healthCheck)
	app.Static("/downloads", downloadDir)

	go cleanupOldFiles()

	log.Println("Server running on http://localhost:3000")
	log.Printf("Downloads will be saved to: %s", downloadDir)
	log.Fatal(app.Listen(":3000"))
}

// ─── Workers ──────────────────────────────────────────────────────────────────

func downloadWorker(id int) {
	for req := range downloadQueue {
		downloadID := generateID()

		download := &Download{
			ID:         downloadID,
			URL:        req.URL,
			FileName:   req.FileName,
			Status:     "starting",
			Progress:   0,
			StartTime:  time.Now(),
			IsPlaylist: req.DownloadType == "playlist",
		}

		downloadsMux.Lock()
		downloads[downloadID] = download
		downloadsMux.Unlock()

		isDirect := strings.Contains(req.URL, "googlevideo.com") ||
			strings.Contains(req.URL, "cloudfront.net") ||
			isDirectURL(req.URL)

		if isDirect {
			downloadDirect(req, downloadID)
		} else if req.DownloadType == "playlist" {
			downloadPlaylist(req, downloadID)
		} else {
			downloadYouTube(req, downloadID)
		}
	}
}

// ─── Handlers ─────────────────────────────────────────────────────────────────

func checkYtDlp() bool {
	return exec.Command("yt-dlp", "--version").Run() == nil
}

func handleWebSocket(c *websocket.Conn) {
	id := generateID()
	clientsMux.Lock()
	clients[c] = id
	clientsMux.Unlock()

	defer func() {
		clientsMux.Lock()
		delete(clients, c)
		clientsMux.Unlock()
		c.Close()
	}()

	for {
		if _, _, err := c.ReadMessage(); err != nil {
			break
		}
	}
}

func broadcast(update ProgressUpdate) {
	data, _ := json.Marshal(update)
	clientsMux.RLock()
	defer clientsMux.RUnlock()
	for client := range clients {
		go func(c *websocket.Conn) {
			c.WriteMessage(websocket.TextMessage, data)
		}(client)
	}
}

func healthCheck(c *fiber.Ctx) error {
	return c.JSON(fiber.Map{
		"status":        "ok",
		"downloadDir":   downloadDir,
		"activeClients": len(clients),
		"downloads":     len(downloads),
		"workerCount":   workerCount,
	})
}

func getVideoInfo(c *fiber.Ctx) error {
	var req struct {
		URL string `json:"url"`
	}
	if err := c.BodyParser(&req); err != nil {
		return c.Status(400).JSON(fiber.Map{"error": "Invalid request"})
	}
	if req.URL == "" {
		return c.Status(400).JSON(fiber.Map{"error": "URL is required"})
	}

	isPlaylist := strings.Contains(req.URL, "list=") ||
		strings.Contains(req.URL, "playlist") ||
		strings.Contains(req.URL, "&index=")

	cmd := exec.Command("yt-dlp", "-J", "--skip-download", "--no-warnings", req.URL)
	output, err := cmd.Output()
	if err != nil {
		return c.Status(500).JSON(fiber.Map{"error": "Failed to fetch video info"})
	}

	var rawInfo map[string]interface{}
	if err := json.Unmarshal(output, &rawInfo); err != nil {
		return c.Status(500).JSON(fiber.Map{"error": "Failed to parse video info"})
	}

	info := VideoInfo{
		Title:       getString(rawInfo, "title"),
		Duration:    getInt(rawInfo, "duration"),
		Channel:     getString(rawInfo, "channel"),
		ViewCount:   getInt64(rawInfo, "view_count"),
		Thumbnail:   getString(rawInfo, "thumbnail"),
		Description: getString(rawInfo, "description"),
		Uploader:    getString(rawInfo, "uploader"),
		UploadDate:  getString(rawInfo, "upload_date"),
		IsPlaylist:  isPlaylist,
	}

	if isPlaylist {
		cmd := exec.Command("yt-dlp", "--flat-playlist", "--print-json", req.URL)
		if out, err := cmd.Output(); err == nil {
			count := 0
			for _, line := range strings.Split(string(out), "\n") {
				if strings.TrimSpace(line) != "" {
					count++
				}
			}
			info.PlaylistCount = count
		}
	}

	return c.JSON(info)
}

func startDownload(c *fiber.Ctx) error {
	var req DownloadRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(400).JSON(fiber.Map{"success": false, "error": "Invalid request"})
	}
	if req.URL == "" {
		return c.Status(400).JSON(fiber.Map{"success": false, "error": "URL is required"})
	}

	if req.DownloadType == "" {
		if strings.Contains(req.URL, "list=") {
			req.DownloadType = "playlist"
		} else {
			req.DownloadType = "single"
		}
	}

	select {
	case downloadQueue <- req:
		return c.JSON(fiber.Map{"success": true, "message": "Download queued", "type": req.DownloadType})
	default:
		return c.Status(503).JSON(fiber.Map{"success": false, "error": "Download queue is full"})
	}
}

func listDownloads(c *fiber.Ctx) error {
	downloadsMux.RLock()
	defer downloadsMux.RUnlock()
	list := make([]*Download, 0, len(downloads))
	for _, d := range downloads {
		list = append(list, d)
	}
	return c.JSON(list)
}

func cancelDownload(c *fiber.Ctx) error {
	id := c.Params("id")
	downloadsMux.Lock()
	delete(downloads, id)
	downloadsMux.Unlock()
	activeMux.Lock()
	delete(activeDownload, id)
	activeMux.Unlock()
	return c.JSON(fiber.Map{"success": true})
}

// ─── Download Logic ───────────────────────────────────────────────────────────

func isDirectURL(url string) bool {
	lowerURL := strings.ToLower(url)
	for _, ext := range []string{".mp4", ".mp3", ".webm", ".mkv", ".avi", ".mov", ".flv", ".m4a", ".wav"} {
		if strings.Contains(lowerURL, ext) {
			return true
		}
	}
	return false
}

func downloadDirect(req DownloadRequest, downloadID string) {
	activeMux.Lock()
	if activeDownload[downloadID] {
		activeMux.Unlock()
		return
	}
	activeDownload[downloadID] = true
	activeMux.Unlock()
	defer func() {
		activeMux.Lock()
		delete(activeDownload, downloadID)
		activeMux.Unlock()
	}()

	fileName := sanitizeFileName(req.FileName)
	if fileName == "" {
		ext := detectExtension(req.URL)
		fileName = fmt.Sprintf("download_%s%s", time.Now().Format("20060102_150405"), ext)
	} else if !strings.Contains(fileName, ".") {
		fileName += detectExtension(req.URL)
	}

	outputPath := filepath.Join(downloadDir, fileName)
	out, err := os.Create(outputPath)
	if err != nil {
		broadcast(ProgressUpdate{ID: downloadID, Error: err.Error()})
		return
	}
	defer out.Close()

	client := &http.Client{
		Timeout: 0,
		Transport: &http.Transport{
			MaxIdleConns:          100,
			MaxIdleConnsPerHost:   100,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
		},
	}

	httpReq, err := http.NewRequest("GET", req.URL, nil)
	if err != nil {
		broadcast(ProgressUpdate{ID: downloadID, Error: err.Error()})
		return
	}
	httpReq.Header.Set("User-Agent", "Mozilla/5.0")

	resp, err := client.Do(httpReq)
	if err != nil {
		broadcast(ProgressUpdate{ID: downloadID, Error: err.Error()})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		broadcast(ProgressUpdate{ID: downloadID, Error: fmt.Sprintf("HTTP %d", resp.StatusCode)})
		return
	}

	totalSize := resp.ContentLength
	var downloaded int64
	startTime := time.Now()
	lastBroadcast := time.Now()
	buffer := make([]byte, 512*1024)

	for {
		n, err := resp.Body.Read(buffer)
		if n > 0 {
			if _, writeErr := out.Write(buffer[:n]); writeErr != nil {
				broadcast(ProgressUpdate{ID: downloadID, Error: writeErr.Error()})
				return
			}
			downloaded += int64(n)

			if time.Since(lastBroadcast) > 300*time.Millisecond {
				elapsed := time.Since(startTime).Seconds()
				speed := float64(downloaded) / elapsed
				progress := float64(downloaded) / float64(totalSize)
				eta := ""
				if speed > 0 && totalSize > 0 {
					remaining := float64(totalSize-downloaded) / speed
					eta = formatDuration(time.Duration(remaining) * time.Second)
				}
				broadcast(ProgressUpdate{
					ID:       downloadID,
					Progress: progress,
					Status:   fmt.Sprintf("%.0f%%", progress*100),
					Speed:    formatBytes(int64(speed)) + "/s",
					Size:     fmt.Sprintf("%s / %s", formatBytes(downloaded), formatBytes(totalSize)),
					ETA:      eta,
					FileName: fileName,
				})
				lastBroadcast = time.Now()
			}
		}

		if err == io.EOF {
			broadcast(ProgressUpdate{
				ID:        downloadID,
				Progress:  1.0,
				Status:    "Complete",
				Size:      formatBytes(totalSize),
				FileName:  fileName,
				Completed: true,
			})
			return
		}
		if err != nil {
			broadcast(ProgressUpdate{ID: downloadID, Error: err.Error()})
			return
		}
	}
}

func downloadPlaylist(req DownloadRequest, downloadID string) {
	activeMux.Lock()
	if activeDownload[downloadID] {
		activeMux.Unlock()
		return
	}
	activeDownload[downloadID] = true
	activeMux.Unlock()
	defer func() {
		activeMux.Lock()
		delete(activeDownload, downloadID)
		activeMux.Unlock()
	}()

	cmd := exec.Command("yt-dlp",
		"--flat-playlist", "--print-json",
		"--cookies-from-browser", "chrome",
		"--user-agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
		req.URL,
	)
	output, err := cmd.Output()
	if err != nil {
		broadcast(ProgressUpdate{ID: downloadID, Error: "Failed to get playlist info"})
		return
	}

	var entries []string
	for _, line := range strings.Split(string(output), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var entry map[string]interface{}
		if err := json.Unmarshal([]byte(line), &entry); err == nil {
			if url, ok := entry["url"].(string); ok {
				entries = append(entries, url)
			}
		}
	}

	totalItems := len(entries)
	if totalItems == 0 {
		broadcast(ProgressUpdate{ID: downloadID, Error: "No videos found in playlist"})
		return
	}

	downloadsMux.Lock()
	if dl, exists := downloads[downloadID]; exists {
		dl.TotalItems = totalItems
	}
	downloadsMux.Unlock()

	for i, entryURL := range entries {
		currentItem := i + 1

		downloadsMux.Lock()
		if dl, exists := downloads[downloadID]; exists {
			dl.CurrentItem = currentItem
		}
		downloadsMux.Unlock()

		broadcast(ProgressUpdate{
			ID:          downloadID,
			Status:      fmt.Sprintf("Downloading %d/%d", currentItem, totalItems),
			CurrentItem: currentItem,
			TotalItems:  totalItems,
			IsPlaylist:  true,
		})

		videoReq := DownloadRequest{
			URL:      entryURL,
			Format:   req.Format,
			Quality:  req.Quality,
			FileName: req.FileName,
			Start:    req.Start,
			End:      req.End,
		}
		downloadYouTube(videoReq, downloadID)
		time.Sleep(1 * time.Second)
	}

	broadcast(ProgressUpdate{
		ID:         downloadID,
		Progress:   1.0,
		Status:     "Playlist Complete",
		Completed:  true,
		IsPlaylist: true,
	})
}

func downloadYouTube(req DownloadRequest, downloadID string) {
	activeMux.Lock()
	if activeDownload[downloadID] {
		activeMux.Unlock()
		return
	}
	activeDownload[downloadID] = true
	activeMux.Unlock()
	defer func() {
		activeMux.Lock()
		delete(activeDownload, downloadID)
		activeMux.Unlock()
	}()

	fileName := sanitizeFileName(req.FileName)
	outputTemplate := filepath.Join(downloadDir, "%(title)s.%(ext)s")
	if fileName != "" {
		outputTemplate = filepath.Join(downloadDir, fileName+".%(ext)s")
	}

	baseArgs := []string{
		"-o", outputTemplate,
		"--no-playlist",
		"--newline",
		"--no-warnings",
		"--no-check-certificate",
		"--prefer-free-formats",
		"--merge-output-format", "mp4",
		"--concurrent-fragments", "5",
		"--buffer-size", "16K",
		"--http-chunk-size", "10M",
		// ── Anti-403 fixes ──────────────────────────────
		"--cookies-from-browser", "chrome",           // use your Chrome cookies
		"--user-agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
		"--add-header", "Accept-Language:en-US,en;q=0.9",
		"--extractor-args", "youtube:player_client=web",
		"--sleep-interval", "2",
		"--max-sleep-interval", "5",
		"--retries", "5",
	}

	var args []string
	if req.Format == "audio" {
		args = append(baseArgs, "-x", "--audio-format", "mp3", "--audio-quality", "0", "--embed-thumbnail", "--add-metadata")
	} else {
		quality := "bestvideo+bestaudio/best"
		if req.Quality != "best" && req.Quality != "" {
			quality = fmt.Sprintf("bestvideo[height<=%s][ext=mp4]+bestaudio[ext=m4a]/best[height<=%s]", req.Quality, req.Quality)
		}
		args = append(baseArgs, "-f", quality)
	}

	if req.Start != "" {
		args = append(args, "--download-sections", fmt.Sprintf("*%s-", req.Start))
	}
	if req.End != "" {
		args = append(args, "--download-sections", fmt.Sprintf("*-%s", req.End))
	}
	args = append(args, req.URL)

	cmd := exec.Command("yt-dlp", args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		broadcast(ProgressUpdate{ID: downloadID, Error: err.Error()})
		return
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		broadcast(ProgressUpdate{ID: downloadID, Error: err.Error()})
		return
	}
	if err := cmd.Start(); err != nil {
		broadcast(ProgressUpdate{ID: downloadID, Error: err.Error()})
		return
	}

	go func() {
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			log.Println("[yt-dlp error]", scanner.Text())
		}
	}()

	scanner := bufio.NewScanner(stdout)
	lastBroadcast := time.Now()
	var finalFileName string

	for scanner.Scan() {
		line := scanner.Text()

		if strings.Contains(line, "[download] Destination:") {
			parts := strings.Split(line, "Destination:")
			if len(parts) > 1 {
				finalFileName = filepath.Base(strings.TrimSpace(parts[1]))
			}
		}

		if !strings.Contains(line, "[download]") {
			continue
		}
		if time.Since(lastBroadcast) < 200*time.Millisecond {
			continue
		}

		var progress float64
		var speed, size, eta string

		if m := regexp.MustCompile(`(\d+\.?\d*)%`).FindStringSubmatch(line); len(m) > 1 {
			fmt.Sscanf(m[1], "%f", &progress)
		}
		if m := regexp.MustCompile(`(\d+\.?\d*[KMG]iB/s)`).FindStringSubmatch(line); len(m) > 1 {
			speed = m[1]
		}
		if m := regexp.MustCompile(`of\s+(~?\d+\.?\d*[KMG]iB)`).FindStringSubmatch(line); len(m) > 1 {
			size = m[1]
		}
		if m := regexp.MustCompile(`ETA\s+(\d+:\d+)`).FindStringSubmatch(line); len(m) > 1 {
			eta = m[1]
		}

		broadcast(ProgressUpdate{
			ID:       downloadID,
			Progress: progress / 100,
			Status:   fmt.Sprintf("%.0f%%", progress),
			Speed:    speed,
			Size:     size,
			ETA:      eta,
			FileName: finalFileName,
		})
		lastBroadcast = time.Now()
	}

	if err := cmd.Wait(); err != nil {
		broadcast(ProgressUpdate{ID: downloadID, Error: "Download failed"})
		return
	}

	broadcast(ProgressUpdate{
		ID:        downloadID,
		Progress:  1.0,
		Status:    "Complete",
		FileName:  finalFileName,
		Completed: true,
	})
}

// ─── Utilities ────────────────────────────────────────────────────────────────

func generateID() string {
	return fmt.Sprintf("%x", md5.Sum([]byte(fmt.Sprintf("%d", time.Now().UnixNano()))))[:8]
}

func sanitizeFileName(name string) string {
	if name == "" {
		return ""
	}
	name = regexp.MustCompile(`[<>:"/\\|?*\x00-\x1f]`).ReplaceAllString(name, "_")
	name = strings.TrimSpace(name)
	if len(name) > 200 {
		name = name[:200]
	}
	return name
}

func detectExtension(url string) string {
	lowerURL := strings.ToLower(url)
	switch {
	case strings.Contains(lowerURL, "mime=audio") || strings.Contains(lowerURL, ".m4a"):
		return ".m4a"
	case strings.Contains(lowerURL, ".mp3"):
		return ".mp3"
	case strings.Contains(lowerURL, ".webm"):
		return ".webm"
	default:
		return ".mp4"
	}
}

func formatBytes(bytes int64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

func formatDuration(d time.Duration) string {
	d = d.Round(time.Second)
	h := d / time.Hour
	d -= h * time.Hour
	m := d / time.Minute
	d -= m * time.Minute
	s := d / time.Second
	if h > 0 {
		return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%02d:%02d", m, s)
}

func cleanupOldFiles() {
	ticker := time.NewTicker(24 * time.Hour)
	for range ticker.C {
		files, err := os.ReadDir(downloadDir)
		if err != nil {
			continue
		}
		cutoff := time.Now().Add(-7 * 24 * time.Hour)
		for _, file := range files {
			info, err := file.Info()
			if err != nil {
				continue
			}
			if info.ModTime().Before(cutoff) {
				os.Remove(filepath.Join(downloadDir, file.Name()))
			}
		}
	}
}

func getString(m map[string]interface{}, key string) string {
	if v, ok := m[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func getInt(m map[string]interface{}, key string) int {
	if v, ok := m[key]; ok {
		if f, ok := v.(float64); ok {
			return int(f)
		}
	}
	return 0
}

func getInt64(m map[string]interface{}, key string) int64 {
	if v, ok := m[key]; ok {
		if f, ok := v.(float64); ok {
			return int64(f)
		}
	}
	return 0
}

// ─── HTML ─────────────────────────────────────────────────────────────────────

func serveHTML(c *fiber.Ctx) error {
	html := `<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>YT Downloader Pro</title>
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Space+Mono:wght@400;700&family=DM+Sans:wght@300;400;500;600&display=swap');

        :root {
            --bg: #0d0d0d;
            --surface: #161616;
            --border: #2a2a2a;
            --accent: #e8ff47;
            --accent-dim: rgba(232,255,71,0.12);
            --text: #f0f0f0;
            --muted: #666;
            --red: #ff4d4d;
            --green: #4dff91;
            --blue: #4da6ff;
        }

        * { box-sizing: border-box; margin: 0; padding: 0; }

        body {
            background: var(--bg);
            color: var(--text);
            font-family: 'DM Sans', sans-serif;
            min-height: 100vh;
            padding: 40px 20px;
        }

        .container { max-width: 720px; margin: 0 auto; }

        header {
            display: flex;
            align-items: baseline;
            gap: 12px;
            margin-bottom: 40px;
        }

        header h1 {
            font-family: 'Space Mono', monospace;
            font-size: 1.4rem;
            color: var(--accent);
            letter-spacing: -0.5px;
        }

        header span {
            font-size: 0.75rem;
            color: var(--muted);
            font-family: 'Space Mono', monospace;
        }

        .card {
            background: var(--surface);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 24px;
            margin-bottom: 16px;
        }

        label {
            display: block;
            font-size: 0.75rem;
            color: var(--muted);
            text-transform: uppercase;
            letter-spacing: 0.08em;
            margin-bottom: 8px;
            font-family: 'Space Mono', monospace;
        }

        input, textarea, select {
            width: 100%;
            background: var(--bg);
            border: 1px solid var(--border);
            border-radius: 8px;
            color: var(--text);
            font-family: 'DM Sans', sans-serif;
            font-size: 0.95rem;
            padding: 12px 14px;
            outline: none;
            transition: border-color 0.2s;
        }

        input:focus, textarea:focus, select:focus {
            border-color: var(--accent);
        }

        textarea { resize: vertical; min-height: 72px; }

        .row { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-top: 16px; }
        .row-3 { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 16px; margin-top: 16px; }

        .field { margin-top: 16px; }

        button {
            font-family: 'Space Mono', monospace;
            font-size: 0.85rem;
            font-weight: 700;
            padding: 12px 24px;
            border: none;
            border-radius: 8px;
            cursor: pointer;
            transition: all 0.15s;
        }

        .btn-primary {
            background: var(--accent);
            color: #000;
            width: 100%;
            margin-top: 20px;
            letter-spacing: 0.04em;
        }

        .btn-primary:hover { background: #d4eb3c; }
        .btn-primary:disabled { opacity: 0.5; cursor: not-allowed; }

        .btn-outline {
            background: transparent;
            color: var(--accent);
            border: 1px solid var(--accent);
            padding: 9px 18px;
        }

        .btn-outline:hover { background: var(--accent-dim); }

        .btn-danger {
            background: transparent;
            color: var(--red);
            border: 1px solid rgba(255,77,77,0.3);
            padding: 9px 18px;
        }

        /* Video Info */
        .info-box {
            display: none;
            background: var(--bg);
            border: 1px solid var(--border);
            border-radius: 8px;
            padding: 14px;
            margin-top: 14px;
        }

        .info-title { font-weight: 500; margin-bottom: 6px; }

        .info-meta {
            font-size: 0.8rem;
            color: var(--muted);
            font-family: 'Space Mono', monospace;
        }

        /* Playlist */
        .playlist-badge {
            display: none;
            align-items: center;
            gap: 8px;
            margin-top: 12px;
            padding: 10px 14px;
            background: rgba(77,166,255,0.1);
            border: 1px solid rgba(77,166,255,0.25);
            border-radius: 8px;
            font-size: 0.85rem;
            color: var(--blue);
        }

        .playlist-badge svg { flex-shrink: 0; }

        .playlist-actions {
            display: none;
            gap: 10px;
            margin-top: 12px;
        }

        .playlist-actions button { flex: 1; }

        /* Progress */
        .progress-card { display: none; }

        .progress-bar-wrap {
            background: var(--border);
            border-radius: 4px;
            height: 6px;
            overflow: hidden;
            margin: 16px 0;
        }

        .progress-bar {
            height: 100%;
            background: var(--accent);
            border-radius: 4px;
            width: 0%;
            transition: width 0.3s ease;
        }

        .progress-stats {
            display: grid;
            grid-template-columns: repeat(4, 1fr);
            gap: 12px;
        }

        .stat {
            background: var(--bg);
            border: 1px solid var(--border);
            border-radius: 8px;
            padding: 10px 12px;
        }

        .stat-label {
            font-size: 0.7rem;
            color: var(--muted);
            text-transform: uppercase;
            letter-spacing: 0.08em;
            font-family: 'Space Mono', monospace;
            margin-bottom: 4px;
        }

        .stat-value {
            font-size: 0.9rem;
            font-weight: 500;
            font-family: 'Space Mono', monospace;
        }

        .status-line {
            font-size: 0.8rem;
            color: var(--muted);
            font-family: 'Space Mono', monospace;
            margin-top: 8px;
        }

        /* Alert */
        .alert {
            display: none;
            padding: 12px 16px;
            border-radius: 8px;
            font-size: 0.875rem;
            margin-bottom: 16px;
        }

        .alert-success { background: rgba(77,255,145,0.1); border: 1px solid rgba(77,255,145,0.3); color: var(--green); }
        .alert-error   { background: rgba(255,77,77,0.1);  border: 1px solid rgba(255,77,77,0.3);  color: var(--red); }

        /* Spinner */
        @keyframes spin { to { transform: rotate(360deg); } }
        .spinner {
            display: inline-block;
            width: 14px; height: 14px;
            border: 2px solid rgba(0,0,0,0.3);
            border-top-color: #000;
            border-radius: 50%;
            animation: spin 0.7s linear infinite;
            margin-left: 8px;
            vertical-align: middle;
        }

        /* Downloads List */
        .download-item {
            display: flex;
            align-items: center;
            justify-content: space-between;
            padding: 12px 0;
            border-bottom: 1px solid var(--border);
            font-size: 0.875rem;
        }

        .download-item:last-child { border-bottom: none; }

        .dl-name {
            font-family: 'Space Mono', monospace;
            font-size: 0.78rem;
            color: var(--text);
            max-width: 340px;
            overflow: hidden;
            text-overflow: ellipsis;
            white-space: nowrap;
        }

        .badge {
            display: inline-block;
            padding: 2px 8px;
            border-radius: 4px;
            font-size: 0.7rem;
            font-family: 'Space Mono', monospace;
        }

        .badge-active  { background: var(--accent-dim); color: var(--accent); }
        .badge-done    { background: rgba(77,255,145,0.1); color: var(--green); }
        .badge-playlist { background: rgba(77,166,255,0.1); color: var(--blue); }
    </style>
</head>
<body>
<div class="container">
    <header>
        <h1>YT-DL PRO</h1>
        <span>// powered by yt-dlp</span>
    </header>

    <div id="alert" class="alert"></div>

    <!-- URL Input -->
    <div class="card">
        <label>Video or Playlist URL</label>
        <textarea id="url" placeholder="https://youtube.com/watch?v=... or playlist URL" oninput="onURLChange()"></textarea>

        <div id="infoBox" class="info-box">
            <div class="info-title" id="infoTitle"></div>
            <div class="info-meta" id="infoMeta"></div>
        </div>

        <div id="playlistBadge" class="playlist-badge">
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><line x1="8" y1="6" x2="21" y2="6"/><line x1="8" y1="12" x2="21" y2="12"/><line x1="8" y1="18" x2="21" y2="18"/><line x1="3" y1="6" x2="3.01" y2="6"/><line x1="3" y1="12" x2="3.01" y2="12"/><line x1="3" y1="18" x2="3.01" y2="18"/></svg>
            <span id="playlistText">Playlist detected</span>
        </div>

        <div id="playlistActions" class="playlist-actions" style="display:none;flex-direction:row;">
            <button class="btn-outline" onclick="startDownload('single')">This video only</button>
            <button class="btn-outline" onclick="startDownload('playlist')" style="color:var(--blue);border-color:rgba(77,166,255,0.5)">Entire playlist</button>
        </div>
    </div>

    <!-- Options -->
    <div class="card">
        <label>Options</label>
        <div class="row">
            <div>
                <label>Format</label>
                <select id="format">
                    <option value="video">Video (MP4)</option>
                    <option value="audio">Audio (MP3)</option>
                </select>
            </div>
            <div>
                <label>Quality</label>
                <select id="quality">
                    <option value="best">Best</option>
                    <option value="1080">1080p</option>
                    <option value="720">720p</option>
                    <option value="480">480p</option>
                    <option value="360">360p</option>
                </select>
            </div>
        </div>
        <div class="field">
            <label>Custom filename (optional)</label>
            <input type="text" id="fileName" placeholder="Leave blank to use video title">
        </div>
        <div class="row">
            <div>
                <label>Start time (optional)</label>
                <input type="text" id="startTime" placeholder="e.g. 00:01:30">
            </div>
            <div>
                <label>End time (optional)</label>
                <input type="text" id="endTime" placeholder="e.g. 00:03:00">
            </div>
        </div>
        <button class="btn-primary" id="dlBtn" onclick="startDownload('single')">Download</button>
    </div>

    <!-- Progress -->
    <div class="card progress-card" id="progressCard">
        <label>Progress</label>
        <div class="progress-bar-wrap">
            <div class="progress-bar" id="progressBar"></div>
        </div>
        <div class="progress-stats">
            <div class="stat">
                <div class="stat-label">Status</div>
                <div class="stat-value" id="statStatus">—</div>
            </div>
            <div class="stat">
                <div class="stat-label">Speed</div>
                <div class="stat-value" id="statSpeed">—</div>
            </div>
            <div class="stat">
                <div class="stat-label">Size</div>
                <div class="stat-value" id="statSize">—</div>
            </div>
            <div class="stat">
                <div class="stat-label">ETA</div>
                <div class="stat-value" id="statETA">—</div>
            </div>
        </div>
        <div class="status-line" id="statusLine"></div>
    </div>

    <!-- History -->
    <div class="card" id="historyCard" style="display:none;">
        <label>Session downloads</label>
        <div id="historyList"></div>
    </div>
</div>

<script>
    // WebSocket
    const ws = new WebSocket('ws://' + location.host + '/ws');
    ws.onmessage = (e) => handleProgress(JSON.parse(e.data));

    let infoDebounce;
    let isPlaylist = false;

    function onURLChange() {
        clearTimeout(infoDebounce);
        const url = document.getElementById('url').value.trim();
        if (!url) return;
        infoDebounce = setTimeout(() => fetchInfo(url), 800);
    }

    async function fetchInfo(url) {
        try {
            const res = await fetch('/api/info', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({url})
            });
            const data = await res.json();
            if (data.error) return;

            document.getElementById('infoTitle').textContent = data.title || 'Unknown';
            document.getElementById('infoMeta').textContent =
                (data.channel || data.uploader || '') +
                (data.duration ? '  •  ' + fmtDur(data.duration) : '') +
                (data.view_count ? '  •  ' + fmtNum(data.view_count) + ' views' : '');
            document.getElementById('infoBox').style.display = 'block';

            isPlaylist = data.is_playlist;
            if (isPlaylist) {
                document.getElementById('playlistText').textContent =
                    'Playlist · ' + data.playlist_count + ' videos';
                document.getElementById('playlistBadge').style.display = 'flex';
                document.getElementById('playlistActions').style.display = 'flex';
            } else {
                document.getElementById('playlistBadge').style.display = 'none';
                document.getElementById('playlistActions').style.display = 'none';
            }
        } catch {}
    }

    async function startDownload(type) {
        const url = document.getElementById('url').value.trim();
        if (!url) { showAlert('Please enter a URL', 'error'); return; }

        const btn = document.getElementById('dlBtn');
        btn.disabled = true;
        btn.innerHTML = 'Starting<span class="spinner"></span>';

        document.getElementById('progressCard').style.display = 'block';
        resetProgress();

        try {
            const res = await fetch('/api/download', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({
                    url,
                    format: document.getElementById('format').value,
                    quality: document.getElementById('quality').value,
                    fileName: document.getElementById('fileName').value.trim(),
                    start: document.getElementById('startTime').value.trim(),
                    end: document.getElementById('endTime').value.trim(),
                    downloadType: type
                })
            });
            const data = await res.json();
            if (!data.success) throw new Error(data.error || 'Failed');
            showAlert('Download queued' + (type === 'playlist' ? ' (playlist)' : ''), 'success');
        } catch (err) {
            showAlert('Error: ' + err.message, 'error');
            btn.disabled = false;
            btn.innerHTML = 'Download';
            document.getElementById('progressCard').style.display = 'none';
        }
    }

    function handleProgress(d) {
        if (d.error) {
            showAlert('Error: ' + d.error, 'error');
            resetBtn();
            return;
        }

        const pct = Math.round(d.progress * 100);
        document.getElementById('progressBar').style.width = pct + '%';
        document.getElementById('statStatus').textContent = d.status || '—';
        document.getElementById('statSpeed').textContent = d.speed || '—';
        document.getElementById('statSize').textContent = d.size || '—';
        document.getElementById('statETA').textContent = d.eta || '—';

        if (d.isPlaylist && d.totalItems > 0) {
            document.getElementById('statusLine').textContent =
                'Video ' + d.currentItem + ' of ' + d.totalItems +
                (d.fileName ? ' · ' + d.fileName : '');
        } else if (d.fileName) {
            document.getElementById('statusLine').textContent = d.fileName;
        }

        if (d.completed) {
            showAlert(d.isPlaylist ? 'Playlist downloaded!' : 'Download complete!', 'success');
            resetBtn();
            addHistory(d);
            setTimeout(() => {
                document.getElementById('progressCard').style.display = 'none';
                resetProgress();
            }, 6000);
        }
    }

    function addHistory(d) {
        const card = document.getElementById('historyCard');
        const list = document.getElementById('historyList');
        card.style.display = 'block';

        const item = document.createElement('div');
        item.className = 'download-item';
        item.innerHTML =
            '<span class="dl-name">' + escHtml(d.fileName || 'download') + '</span>' +
            '<span class="badge ' + (d.isPlaylist ? 'badge-playlist' : 'badge-done') + '">' +
            (d.isPlaylist ? 'playlist' : 'done') + '</span>';
        list.prepend(item);
    }

    function resetProgress() {
        document.getElementById('progressBar').style.width = '0%';
        ['statStatus','statSpeed','statSize','statETA'].forEach(id => {
            document.getElementById(id).textContent = '—';
        });
        document.getElementById('statusLine').textContent = '';
    }

    function resetBtn() {
        const btn = document.getElementById('dlBtn');
        btn.disabled = false;
        btn.innerHTML = 'Download';
    }

    function showAlert(msg, type) {
        const el = document.getElementById('alert');
        el.textContent = msg;
        el.className = 'alert alert-' + type;
        el.style.display = 'block';
        setTimeout(() => { el.style.display = 'none'; }, 5000);
    }

    function escHtml(s) {
        return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
    }

    function fmtDur(s) {
        const h = Math.floor(s/3600), m = Math.floor((s%3600)/60), sec = s%60;
        if (h > 0) return h + ':' + pad(m) + ':' + pad(sec);
        return m + ':' + pad(sec);
    }

    function fmtNum(n) {
        if (n >= 1e9) return (n/1e9).toFixed(1) + 'B';
        if (n >= 1e6) return (n/1e6).toFixed(1) + 'M';
        if (n >= 1e3) return (n/1e3).toFixed(1) + 'K';
        return n;
    }

    function pad(n) { return String(n).padStart(2,'0'); }
</script>
</body>
</html>`
	return c.Type("html").SendString(html)
}

// suppress unused import warnings
var _ = strconv.Itoa