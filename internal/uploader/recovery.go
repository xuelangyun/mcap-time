package uploader

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"

	"mcap-time/internal/statsdb"
)

var (
	rePRTIdent       = regexp.MustCompile(`(?i)(?:^|[^a-z])PRT[\s_-]*(\d+)(?:$|[^0-9])`)
	reAltPRTIdent    = regexp.MustCompile(`(?i)^(?:PTR|RPT)[\s_-]*(\d+)(?:$|[_+\s-])`)
	reLeadNumIdent   = regexp.MustCompile(`^(\d{1,3})[_+\s-]`)
	reSiteIdent      = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(?:site|siet|场景)[\s_-]*(\d+)(?:$|[^a-z0-9])`)
	reNumberedIdent  = regexp.MustCompile(`(?i)^(?:PRT[\s_-]*)?\d+[_+\s-]+(?:(?:site|siet|场景)[\s_-]*)?(\d+)[_+\s-]+(\d+)(?:$|[_+\s-])`)
	reCollectorIdent = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(?:operator|collector|op|采集员)[\s_-]*(\d+)(?:$|[^a-z0-9])`)
	reAfterSiteIdent = regexp.MustCompile(`^[_+\s-]+(\d+)(?:$|[_+\s-])`)
	reStripSiteTail  = regexp.MustCompile(`(?i)(?:^|[_\s-])site[\s_-]*\d+.*$`)
	reSplitSpaces    = regexp.MustCompile(`[\s_-]+`)
	reDigitsOnly     = regexp.MustCompile(`^\d+$`)
)

var episodeMetaQueues sync.Map

func exclusiveEpisodeMeta(directory string, op func() error) error {
	abs, err := filepath.Abs(directory)
	if err != nil {
		abs = filepath.Clean(directory)
	}
	muAny, _ := episodeMetaQueues.LoadOrStore(abs, &sync.Mutex{})
	mu := muAny.(*sync.Mutex)
	mu.Lock()
	defer mu.Unlock()
	return op()
}

func markerExistsEmpty(directory, name string) (bool, error) {
	info, err := RegularFileInfo(filepath.Join(directory, name))
	if err != nil {
		return false, err
	}
	if info == nil {
		return false, nil
	}
	if info.Size() != 0 {
		return false, fmt.Errorf("质检标记 %s 必须为空文件，请检查数据目录", name)
	}
	return true, nil
}

// WriteEpisodeStatus 原子创建/清理 .qc_pass 或 .qc_fail 空标记文件
func WriteEpisodeStatus(directory, status string) error {
	var marker string
	switch status {
	case "pass":
		marker = passMarkerFile
	case "fail":
		marker = failMarkerFile
	}
	if marker != "" {
		exists, err := markerExistsEmpty(directory, marker)
		if err != nil {
			return err
		}
		if !exists {
			if err := DurableCreateFile(filepath.Join(directory, marker), nil, 0o600); err != nil {
				return err
			}
		}
	}
	for _, name := range []string{passMarkerFile, failMarkerFile} {
		if name == marker {
			continue
		}
		exists, err := markerExistsEmpty(directory, name)
		if err != nil {
			return err
		}
		if exists {
			if err := os.Remove(filepath.Join(directory, name)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// ReadEpisodeStatus 按 MCAP Inspector 优先级读取数据目录的质检状态
func ReadEpisodeStatus(directory, fallback string) (string, error) {
	if fallback == "" {
		fallback = "pending"
	}
	if hasFail, err := markerExistsEmpty(directory, failMarkerFile); err != nil {
		return "", err
	} else if hasFail {
		return "fail", nil
	}
	if hasPass, err := markerExistsEmpty(directory, passMarkerFile); err != nil {
		return "", err
	} else if hasPass {
		return "pass", nil
	}

	status := fallback
	recPath := filepath.Join(directory, qcRecordFile)
	if info, err := RegularFileInfo(recPath); err != nil {
		return "", err
	} else if info != nil {
		raw, err := os.ReadFile(recPath)
		if err != nil {
			return "", err
		}
		var parsed struct {
			Status string `json:"status"`
		}
		if err := json.Unmarshal(raw, &parsed); err != nil {
			return "", err
		}
		if parsed.Status == "pass" || parsed.Status == "fail" || parsed.Status == "pending" {
			status = parsed.Status
		}
	}
	if status == "pass" || status == "fail" {
		if err := WriteEpisodeStatus(directory, status); err != nil {
			return "", err
		}
	}
	return status, nil
}

// QCRecordSummary 描述 qc_record.json 中的关键字段快照
type QCRecordSummary struct {
	SchemaVersion             string          `json:"schema_version"`
	EpisodeUUID               string          `json:"episode_uuid"`
	Status                    string          `json:"status"`
	AcceptanceMethod          string          `json:"acceptance_method,omitempty"`
	InspectionStartedAt       string          `json:"inspection_started_at"`
	InspectionUpdatedAt       string          `json:"inspection_updated_at"`
	InspectionEndedAt         *string         `json:"inspection_ended_at"`
	StartTimeUnix             *string         `json:"start_time_unix"`
	EndTimeUnix               *string         `json:"end_time_unix"`
	StartTimeNS               *string         `json:"start_time_ns"`
	EndTimeNS                 *string         `json:"end_time_ns"`
	CollectionDurationSeconds *float64        `json:"collection_duration_seconds"`
	TimingSource              *string         `json:"timing_source"`
	Inspector                 *CloudUser      `json:"inspector,omitempty"`
	Raw                       json.RawMessage `json:"-"`
}

// EpisodeMetadataBundle 描述单条数据的 meta.json、qc_record.json 与采集时间捆绑结果
type EpisodeMetadataBundle struct {
	Meta       json.RawMessage  // meta.json 原始 JSON 对象
	Inspection *QCRecordSummary // qc_record.json 摘要（含原始 JSON）
	Timing     *RecordingTiming // 采集起止时间
	TaskID     string           // meta.json 中的 task-id
	EnvID      string           // meta.json 中的 environment-id
	OperatorID string           // meta.json 中的 operator-id
	Collector  *CloudUser       // meta.json 中的 collector
	EpisodeID  string           // meta.json 中的 episode-uuid
}

func directorySHA256(directory string) string {
	abs, err := filepath.Abs(directory)
	if err != nil {
		abs = filepath.Clean(directory)
	}
	sum := sha256.Sum256([]byte(abs))
	return hex.EncodeToString(sum[:])
}

func recoveryDirForEpisode(recoveryRoot, directory string) string {
	if strings.TrimSpace(recoveryRoot) != "" {
		return filepath.Join(recoveryRoot, directorySHA256(directory))
	}
	return filepath.Join(directory, ".qc-recovery")
}

type metadataJournalFile struct {
	Name   string  `json:"name"`
	Before *string `json:"before"`
	After  string  `json:"after"`
}

type metadataJournal struct {
	Directory string                `json:"directory"`
	Status    string                `json:"status"`
	Files     []metadataJournalFile `json:"files"`
}

func restoreMetadataJournal(store *statsdb.Store, recoveryRoot, directory string) error {
	if store != nil {
		dirHash := directorySHA256(directory)
		rec, found, err := store.FindPendingMetadataJournal(dirHash)
		if err != nil || !found {
			return err
		}
		if rec.Status != "committed" {
			pairs := []struct {
				name   string
				before string
			}{
				{name: metaJSONFile, before: rec.BeforeMetaJSON},
				{name: qcRecordFile, before: rec.BeforeQCJSON},
			}
			for _, pair := range pairs {
				target := filepath.Join(directory, pair.name)
				if _, err := RegularFileInfo(target); err != nil {
					return err
				}
				if pair.before == "" {
					_ = os.Remove(target)
					continue
				}
				curBytes, readErr := os.ReadFile(target)
				prevBytes := []byte(pair.before)
				if readErr != nil || !bytes.Equal(curBytes, prevBytes) {
					if err := replaceFileContent(target, prevBytes, 0o600, true); err != nil {
						return err
					}
				}
			}
			return store.UpdateMetadataBackupStatus(rec.ID, "rolled_back")
		}
		return store.UpdateMetadataBackupStatus(rec.ID, "completed")
	}

	jPath := filepath.Join(recoveryDirForEpisode(recoveryRoot, directory), "pending-save.json")
	info, err := RegularFileInfo(jPath)
	if err != nil || info == nil {
		return err
	}
	raw, err := os.ReadFile(jPath)
	if err != nil {
		return err
	}
	var journal metadataJournal
	if err := json.Unmarshal(raw, &journal); err != nil {
		return fmt.Errorf("元数据恢复记录无效，请保留备份并联系管理员: %w", err)
	}
	absDir, _ := filepath.Abs(directory)
	if journal.Directory != absDir || len(journal.Files) != 2 || journal.Files[0].Name != metaJSONFile || journal.Files[1].Name != qcRecordFile {
		return fmt.Errorf("元数据恢复记录无效，请保留备份并联系管理员")
	}
	if journal.Status != "committed" {
		for _, entry := range journal.Files {
			target := filepath.Join(directory, entry.Name)
			if _, err := RegularFileInfo(target); err != nil {
				return err
			}
			if entry.Before == nil {
				_ = os.Remove(target)
				continue
			}
			prevBytes, decErr := base64.StdEncoding.DecodeString(*entry.Before)
			if decErr != nil {
				return decErr
			}
			curBytes, readErr := os.ReadFile(target)
			if readErr != nil || !bytes.Equal(curBytes, prevBytes) {
				if err := replaceFileContent(target, prevBytes, 0o600, true); err != nil {
					return err
				}
			}
		}
	}
	return os.Remove(jPath)
}

func readJSONObjectBytes(filePath string) (json.RawMessage, error) {
	info, err := RegularFileInfo(filePath)
	if err != nil {
		return nil, err
	}
	if info == nil {
		return nil, nil
	}
	raw, err := os.ReadFile(filePath)
	if err != nil {
		return nil, err
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("无法读取 %s，已保留原文件: JSON 顶层必须是对象", filepath.Base(filePath))
	}
	return json.RawMessage(bytes.TrimSpace(raw)), nil
}

// LoadEpisodeMetadata 加载单条数据的 meta.json、qc_record.json 并提取采集时间
func LoadEpisodeMetadata(recoveryRoot, directory string) (EpisodeMetadataBundle, error) {
	return LoadEpisodeMetadataWithStore(nil, recoveryRoot, directory)
}

// LoadEpisodeMetadataWithStore 优先从 SQLite upload_metadata_backups 检查恢复未完成事务后加载元数据
func LoadEpisodeMetadataWithStore(store *statsdb.Store, recoveryRoot, directory string) (EpisodeMetadataBundle, error) {
	var out EpisodeMetadataBundle
	err := exclusiveEpisodeMeta(directory, func() error {
		if err := restoreMetadataJournal(store, recoveryRoot, directory); err != nil {
			return err
		}
		metaRaw, err := readJSONObjectBytes(filepath.Join(directory, metaJSONFile))
		if err != nil {
			return err
		}
		recRaw, err := readJSONObjectBytes(filepath.Join(directory, qcRecordFile))
		if err != nil {
			return err
		}
		out.Meta = metaRaw
		if len(metaRaw) > 0 {
			var m struct {
				EpisodeUUID string     `json:"episode-uuid"`
				TaskID      string     `json:"task-id"`
				EnvID       string     `json:"environment-id"`
				OperatorID  string     `json:"operator-id"`
				Collector   *CloudUser `json:"collector"`
			}
			if err := json.Unmarshal(metaRaw, &m); err == nil {
				out.EpisodeID = strings.TrimSpace(m.EpisodeUUID)
				out.TaskID = strings.TrimSpace(m.TaskID)
				out.EnvID = strings.TrimSpace(m.EnvID)
				out.OperatorID = strings.TrimSpace(m.OperatorID)
				out.Collector = m.Collector
			}
		}
		if len(recRaw) > 0 {
			var rec QCRecordSummary
			if err := json.Unmarshal(recRaw, &rec); err != nil {
				return err
			}
			rec.Raw = recRaw
			out.Inspection = &rec
			if rec.StartTimeNS != nil && rec.EndTimeNS != nil && reDigitsOnly.MatchString(*rec.StartTimeNS) && reDigitsOnly.MatchString(*rec.EndTimeNS) {
				startNS, err1 := strconv.ParseUint(*rec.StartTimeNS, 10, 64)
				endNS, err2 := strconv.ParseUint(*rec.EndTimeNS, 10, 64)
				if err1 == nil && err2 == nil && endNS >= startNS {
					src := "mcap"
					if rec.TimingSource != nil && *rec.TimingSource != "" {
						src = *rec.TimingSource
					}
					t, err := makeRecordingTiming(startNS, endNS, src)
					if err != nil {
						return err
					}
					out.Timing = &t
				}
			}
		}
		return nil
	})
	return out, err
}

// InferredCollection 描述从任务目录名推断出的任务号、环境编号与采集员
type InferredCollection struct {
	Directory     string // 任务目录名
	TaskQuery     string // 规范化任务号查询（如 PRT-544）
	TaskID        string // 唯一匹配到的云端任务 ID
	EnvironmentID string // 推断的场景/环境 ID（如 site_001）
	OperatorID    string // 推断的操作员后缀
}

func cleanNFKC(s string) string {
	return strings.TrimSpace(norm.NFKC.String(s))
}

func normKey(s string) string {
	return reSplitSpaces.ReplaceAllString(strings.ToLower(cleanNFKC(s)), "")
}

func taskIdent(t CloudTask) string {
	if t.ID != "" {
		return t.ID
	}
	return t.TaskID
}

func taskLabel(t CloudTask) string {
	if t.Name != "" {
		return t.Name
	}
	return t.TaskName
}

func taskCompareKey(v string) string {
	c := cleanNFKC(v)
	if m := regexp.MustCompile(`(?i)^PRT[\s_-]*(\d+)$`).FindStringSubmatch(c); len(m) == 2 {
		n, _ := strconv.Atoi(m[1])
		return fmt.Sprintf("prt%d", n)
	}
	return normKey(c)
}

// InferCollection 根据任务目录名与云端任务清单推断 taskId / environmentId / operatorId
func InferCollection(taskDir string, tasks []CloudTask) InferredCollection {
	dir := cleanNFKC(taskDir)
	var identNum string
	if m := rePRTIdent.FindStringSubmatch(dir); len(m) == 2 {
		identNum = m[1]
	} else if m := reAltPRTIdent.FindStringSubmatch(dir); len(m) == 2 {
		identNum = m[1]
	} else if m := reLeadNumIdent.FindStringSubmatch(dir); len(m) == 2 {
		identNum = m[1]
	}

	siteMatch := reSiteIdent.FindStringSubmatchIndex(dir)
	var siteNum, opAfterSite string
	if len(siteMatch) >= 4 {
		siteNum = dir[siteMatch[2]:siteMatch[3]]
		tail := dir[siteMatch[1]:]
		if m := reAfterSiteIdent.FindStringSubmatch(tail); len(m) == 2 {
			opAfterSite = m[1]
		}
	}

	var numSite, numOp string
	if m := reNumberedIdent.FindStringSubmatch(dir); len(m) == 3 {
		numSite = m[1]
		numOp = m[2]
	}
	var opCollector string
	if m := reCollectorIdent.FindStringSubmatch(dir); len(m) == 2 {
		opCollector = m[1]
	}

	taskQuery := ""
	if identNum != "" {
		n, _ := strconv.Atoi(identNum)
		taskQuery = fmt.Sprintf("PRT-%03d", n)
	} else {
		taskQuery = strings.TrimSpace(reStripSiteTail.ReplaceAllString(dir, ""))
	}

	var candidates []CloudTask
	if identNum != "" {
		want := taskCompareKey(taskQuery)
		for _, t := range tasks {
			if taskCompareKey(taskIdent(t)) == want {
				candidates = append(candidates, t)
			}
		}
	} else {
		dirKey := normKey(dir)
		for _, t := range tasks {
			lbl := taskLabel(t)
			if lbl != "" && strings.Contains(dirKey, normKey(lbl)) {
				candidates = append(candidates, t)
			}
		}
	}

	matchedTaskID := ""
	if len(candidates) == 1 {
		matchedTaskID = taskIdent(candidates[0])
	}
	finalSite := siteNum
	if finalSite == "" {
		finalSite = numSite
	}
	envID := ""
	if finalSite != "" {
		envID = "site_" + finalSite
	}
	opID := opCollector
	if opID == "" {
		opID = numOp
	}
	if opID == "" {
		opID = opAfterSite
	}

	return InferredCollection{
		Directory:     dir,
		TaskQuery:     taskQuery,
		TaskID:        matchedTaskID,
		EnvironmentID: envID,
		OperatorID:    opID,
	}
}

func saveMetadataPair(store *statsdb.Store, recoveryRoot, directory string, metaBytes, recBytes []byte) error {
	if store != nil {
		var oldMeta, oldQC string
		for _, name := range []string{metaJSONFile, qcRecordFile} {
			target := filepath.Join(directory, name)
			if _, err := RegularFileInfo(target); err != nil {
				return err
			}
			if raw, err := os.ReadFile(target); err == nil {
				if name == metaJSONFile {
					oldMeta = string(raw)
				} else {
					oldQC = string(raw)
				}
			} else if !os.IsNotExist(err) {
				return err
			}
		}
		journalID, err := store.SaveUploadMetadataBackup(statsdb.UploadMetadataBackupRecord{
			EpisodeID:      filepath.Base(directory),
			DirectoryHash:  directorySHA256(directory),
			BackupKind:     "pending_save",
			Status:         "pending",
			BeforeMetaJSON: oldMeta,
			BeforeQCJSON:   oldQC,
			AfterMetaJSON:  string(metaBytes),
			AfterQCJSON:    string(recBytes),
		})
		if err != nil {
			return err
		}
		for _, item := range []struct {
			name string
			next []byte
		}{
			{name: metaJSONFile, next: metaBytes},
			{name: qcRecordFile, next: recBytes},
		} {
			if err := replaceFileContent(filepath.Join(directory, item.name), item.next, 0o600, true); err != nil {
				_ = restoreMetadataJournal(store, recoveryRoot, directory)
				return err
			}
		}
		if err := store.UpdateMetadataBackupStatus(journalID, "committed"); err != nil {
			return err
		}
		return store.UpdateMetadataBackupStatus(journalID, "completed")
	}

	recDir := recoveryDirForEpisode(recoveryRoot, directory)
	if err := os.MkdirAll(recDir, 0o700); err != nil {
		return err
	}
	jPath := filepath.Join(recDir, "pending-save.json")
	absDir, _ := filepath.Abs(directory)

	items := []struct {
		name string
		next []byte
	}{
		{name: metaJSONFile, next: metaBytes},
		{name: qcRecordFile, next: recBytes},
	}

	var files []metadataJournalFile
	for _, it := range items {
		target := filepath.Join(directory, it.name)
		if _, err := RegularFileInfo(target); err != nil {
			return err
		}
		var beforePtr *string
		if oldBytes, err := os.ReadFile(target); err == nil {
			enc := base64.StdEncoding.EncodeToString(oldBytes)
			beforePtr = &enc
		} else if !os.IsNotExist(err) {
			return err
		}
		files = append(files, metadataJournalFile{
			Name:   it.name,
			Before: beforePtr,
			After:  string(it.next),
		})
	}

	journal := metadataJournal{
		Directory: absDir,
		Status:    "pending",
		Files:     files,
	}
	if err := AtomicWriteJSON(jPath, journal); err != nil {
		return err
	}

	for _, entry := range files {
		if err := replaceFileContent(filepath.Join(directory, entry.Name), []byte(entry.After), 0o600, true); err != nil {
			_ = restoreMetadataJournal(nil, recoveryRoot, directory)
			return err
		}
	}
	journal.Status = "committed"
	if err := AtomicWriteJSON(jPath, journal); err != nil {
		return err
	}
	_ = os.Remove(jPath)
	return nil
}

func ensureMetadataBackup(store *statsdb.Store, recoveryRoot, directory string) error {
	metaPath := filepath.Join(directory, metaJSONFile)
	orig, err := os.ReadFile(metaPath)
	if err != nil {
		return err
	}
	if store != nil {
		dirHash := directorySHA256(directory)
		if has, err := store.HasOriginalMetaBackup(dirHash); err == nil && has {
			return nil
		}
		_, dbErr := store.SaveUploadMetadataBackup(statsdb.UploadMetadataBackupRecord{
			EpisodeID:      filepath.Base(directory),
			DirectoryHash:  dirHash,
			BackupKind:     "before_qc",
			Status:         "saved",
			BeforeMetaJSON: string(orig),
		})
		backup := filepath.Join(directory, "meta.before-qc.json")
		if info, lerr := RegularFileInfo(backup); lerr == nil && info == nil {
			_ = DurableCreateFile(backup, orig, 0o600)
		}
		return dbErr
	}

	backup := filepath.Join(directory, "meta.before-qc.json")
	fallback := filepath.Join(recoveryDirForEpisode(recoveryRoot, directory), "original-meta.json")
	if info, err := RegularFileInfo(fallback); err == nil && info != nil {
		return nil
	}

	for _, dest := range []string{backup, fallback} {
		if info, err := RegularFileInfo(dest); err == nil && info != nil {
			return nil
		}
		if dest == fallback {
			if err := os.MkdirAll(filepath.Dir(fallback), 0o700); err != nil {
				return err
			}
		}
		if err := DurableCreateFile(dest, orig, 0o600); err != nil {
			if cur, rerr := os.ReadFile(dest); rerr == nil && bytes.Equal(cur, orig) {
				return nil
			}
			if dest == backup {
				continue
			}
			return err
		}
		return nil
	}
	return nil
}

// SaveAutoAcceptMetadataRequest 描述自动验收写入本地 meta.json 与 qc_record.json 的参数
type SaveAutoAcceptMetadataRequest struct {
	Store        *statsdb.Store
	RecoveryRoot string
	Row          EpisodeRow
	Task         CloudTask
	EnvID        string
	OperatorID   string
	User         CloudUser
	Timing       RecordingTiming
	Defaults     json.RawMessage
	BeforeSave   func(bundle EpisodeMetadataBundle) error
}

// SaveAutoAcceptMetadata 在自动验收流程中备份并原子写入 meta.json 与 qc_record.json
func SaveAutoAcceptMetadata(req SaveAutoAcceptMetadataRequest) (EpisodeMetadataBundle, error) {
	var result EpisodeMetadataBundle
	err := exclusiveEpisodeMeta(req.Row.Directory, func() error {
		if err := restoreMetadataJournal(req.Store, req.RecoveryRoot, req.Row.Directory); err != nil {
			return err
		}
		prevMetaRaw, err := readJSONObjectBytes(filepath.Join(req.Row.Directory, metaJSONFile))
		if err != nil {
			return err
		}
		prevRecRaw, err := readJSONObjectBytes(filepath.Join(req.Row.Directory, qcRecordFile))
		if err != nil {
			return err
		}

		prevObj := make(map[string]any)
		if len(prevMetaRaw) > 0 {
			_ = json.Unmarshal(prevMetaRaw, &prevObj)
		}
		if isOperatorConsentDenied(prevObj) {
			return newManualFixError("原始录制标明操作员未同意，请先核对采集记录。")
		}
		metaObj := cloneJSONValue(prevObj).(map[string]any)
		defaultsObj := make(map[string]any)
		if len(req.Defaults) > 0 {
			if err := json.Unmarshal(req.Defaults, &defaultsObj); err == nil {
				for _, drop := range []string{"robot-id", "robot_model", "device_kit_id", "software_baseline", "city", "state_province", "country"} {
					delete(defaultsObj, drop)
				}
				maps.Copy(metaObj, defaultsObj)
			}
		}

		tID := taskIdent(req.Task)
		scene := req.Task.SceneName
		if scene == "" {
			scene = req.Task.SceneNameAlt
		}
		directoryName := filepath.Base(filepath.ToSlash(req.Row.Directory))
		rec, hasRec := resolveRecordingFromRow(directoryName, req.Row)
		applyProtectedDeviceAndConsentFields(metaObj, prevObj, defaultsObj, rec, hasRec)
		metaObj["episode-uuid"] = directoryName
		metaObj["source_recording_id"] = sanitizePreviousSourceRecordingID(prevObj["source_recording_id"], rec, hasRec)
		if tID != "" {
			metaObj["task-id"] = tID
		}
		if req.EnvID != "" {
			metaObj["environment-id"] = req.EnvID
		}
		if scene != "" {
			metaObj["scene_name"] = scene
		}
		if _, exists := metaObj["operator-id"]; !exists || strings.TrimSpace(fmt.Sprint(metaObj["operator-id"])) == "" {
			metaObj["operator-id"] = req.OperatorID
		}
		metaObj["start_time_unix"] = req.Timing.StartTimeUnix
		metaObj["end_time_unix"] = req.Timing.EndTimeUnix
		metaObj["collection_duration_seconds"] = req.Timing.DurationSeconds
		if _, exists := metaObj["task_variation"]; !exists {
			metaObj["task_variation"] = ""
		}
		if lbl := taskLabel(req.Task); lbl != "" {
			metaObj["task_name"] = lbl
		}
		if req.Task.Instruction != "" {
			metaObj["task_instruction"] = req.Task.Instruction
		}
		if _, exists := metaObj["collector"]; !exists {
			metaObj["collector"] = map[string]any{
				"username": req.OperatorID,
				"supplier": req.User.Supplier,
			}
		}
		if _, exists := metaObj["collection_items"]; !exists {
			metaObj["collection_items"] = []any{}
		}

		nowISO := time.Now().UTC().Format(time.RFC3339Nano)
		recObj := make(map[string]any)
		if len(prevRecRaw) > 0 {
			_ = json.Unmarshal(prevRecRaw, &recObj)
		}
		startedAt := nowISO
		if v, ok := recObj["inspection_started_at"].(string); ok && strings.TrimSpace(v) != "" {
			startedAt = v
		}
		recObj["schema_version"] = "1.0.0"
		recObj["episode_uuid"] = metaObj["episode-uuid"]
		recObj["acceptance_method"] = "automatic"
		recObj["status"] = "pass"
		recObj["inspection_started_at"] = startedAt
		recObj["inspection_updated_at"] = nowISO
		recObj["inspection_ended_at"] = nowISO
		recObj["start_time_unix"] = req.Timing.StartTimeUnix
		recObj["end_time_unix"] = req.Timing.EndTimeUnix
		recObj["start_time_ns"] = req.Timing.StartTimeNs
		recObj["end_time_ns"] = req.Timing.EndTimeNs
		recObj["collection_duration_seconds"] = req.Timing.DurationSeconds
		recObj["timing_source"] = req.Timing.Source
		recObj["incomplete_fields"] = []string{}
		recObj["inspector"] = map[string]any{
			"id":       req.User.ID,
			"username": req.User.Username,
			"supplier": req.User.Supplier,
		}
		recObj["collector"] = metaObj["collector"]
		recObj["task_id"] = tID
		recObj["selected_items"] = metaObj["collection_items"]
		recObj["source_recording_id"] = metaObj["source_recording_id"]
		if outcome, ok := metaObj["task_outcome"].(string); ok && IsTaskOutcome(outcome) {
			recObj["task_outcome"] = outcome
		}

		metaBytes, err := jsonMarshalNoEscapeIndent(metaObj)
		if err != nil {
			return err
		}
		metaBytes = append(metaBytes, '\n')
		recBytes, err := jsonMarshalNoEscapeIndent(recObj)
		if err != nil {
			return err
		}
		recBytes = append(recBytes, '\n')

		if len(prevMetaRaw) > 0 {
			if err := ensureMetadataBackup(req.Store, req.RecoveryRoot, req.Row.Directory); err != nil {
				return err
			}
		}

		var summary QCRecordSummary
		_ = json.Unmarshal(recBytes, &summary)
		summary.Raw = recBytes
		timingCopy := req.Timing
		result = EpisodeMetadataBundle{
			Meta:       bytes.TrimSpace(metaBytes),
			Inspection: &summary,
			Timing:     &timingCopy,
			TaskID:     tID,
			EnvID:      req.EnvID,
			OperatorID: req.OperatorID,
			EpisodeID:  fmt.Sprint(metaObj["episode-uuid"]),
		}
		if req.BeforeSave != nil {
			if err := req.BeforeSave(result); err != nil {
				return err
			}
		}
		return saveMetadataPair(req.Store, req.RecoveryRoot, req.Row.Directory, metaBytes, recBytes)
	})
	return result, err
}

// RestoreEpisodeStatus 更新 qc_record.json 中的 status 字段（若存在）并同步 .qc_pass/.qc_fail 标记文件
func RestoreEpisodeStatus(directory, status string) error {
	recPath := filepath.Join(directory, qcRecordFile)
	if info, err := RegularFileInfo(recPath); err == nil && info != nil {
		if raw, rerr := os.ReadFile(recPath); rerr == nil {
			obj := make(map[string]any)
			if json.Unmarshal(raw, &obj) == nil {
				obj["status"] = status
				obj["inspection_updated_at"] = time.Now().UTC().Format(time.RFC3339Nano)
				if status == "pending" {
					obj["inspection_ended_at"] = nil
				}
				if b, merr := jsonMarshalNoEscapeIndent(obj); merr == nil {
					b = append(b, '\n')
					_ = AtomicWriteFile(recPath, b, 0o600)
				}
			}
		}
	}
	return WriteEpisodeStatus(directory, status)
}

const maxTaskVariationLength = 2048

func normalizeTaskVariation(raw string) (string, error) {
	v := strings.TrimSpace(raw)
	if utf8.RuneCountInString(v) > maxTaskVariationLength {
		return "", fmt.Errorf("任务变化与采集物品说明不能超过 %d 个字符。", maxTaskVariationLength)
	}
	return v, nil
}

// SaveEpisodeTaskVariation 在未登录或元信息不完整时，仅把合格时填写的 task_variation 写入本机 meta.json，避免离线质检丢失说明
func SaveEpisodeTaskVariation(store *statsdb.Store, recoveryRoot, directory, taskVariation string) error {
	variation, err := normalizeTaskVariation(taskVariation)
	if err != nil {
		return err
	}
	return exclusiveEpisodeMeta(directory, func() error {
		if err := restoreMetadataJournal(store, recoveryRoot, directory); err != nil {
			return err
		}
		metaPath := filepath.Join(directory, metaJSONFile)
		prevMetaRaw, err := readJSONObjectBytes(metaPath)
		if err != nil {
			return err
		}
		if variation == "" && len(prevMetaRaw) == 0 {
			return nil
		}
		metaObj := make(map[string]any)
		if len(prevMetaRaw) > 0 {
			_ = json.Unmarshal(prevMetaRaw, &metaObj)
		}
		metaObj["task_variation"] = variation
		metaBytes, err := jsonMarshalNoEscapeIndent(metaObj)
		if err != nil {
			return err
		}
		metaBytes = append(metaBytes, '\n')
		return AtomicWriteFile(metaPath, metaBytes, 0o600)
	})
}

// SaveEpisodeOfflineReviewFields 在未登录或元信息不完整时，将质检填写的 task_outcome / task_variation / source_recording_id 写入本机 meta.json
func SaveEpisodeOfflineReviewFields(store *statsdb.Store, recoveryRoot string, row EpisodeRow, decision string, taskVariation *string, taskOutcome string, sourceRecordingID *string) error {
	var variation string
	if taskVariation != nil {
		v, err := normalizeTaskVariation(*taskVariation)
		if err != nil {
			return err
		}
		variation = v
	}
	outcome := strings.TrimSpace(taskOutcome)
	if outcome != "" && !IsTaskOutcome(outcome) {
		return fmt.Errorf("任务结果只能是 Success、Failure 或 Recovered。")
	}
	directoryName := filepath.Base(filepath.ToSlash(row.Directory))
	rec, hasRec := resolveRecordingFromRow(directoryName, row)
	if sourceRecordingID != nil {
		src := strings.TrimSpace(*sourceRecordingID)
		if src != "" {
			if _, ok := ParseRecordingName(src); !ok || (hasRec && src == rec.ID) {
				return fmt.Errorf("源录制编号应填写切分前录制的完整编号。")
			}
		}
	}
	return exclusiveEpisodeMeta(row.Directory, func() error {
		if err := restoreMetadataJournal(store, recoveryRoot, row.Directory); err != nil {
			return err
		}
		metaPath := filepath.Join(row.Directory, metaJSONFile)
		prevMetaRaw, err := readJSONObjectBytes(metaPath)
		if err != nil {
			return err
		}
		metaObj := make(map[string]any)
		if len(prevMetaRaw) > 0 {
			_ = json.Unmarshal(prevMetaRaw, &metaObj)
		}
		if decision == "pass" && isOperatorConsentDenied(metaObj) {
			return fmt.Errorf("原始录制标明操作员未同意，请先核对采集记录。")
		}
		if taskVariation != nil {
			metaObj["task_variation"] = variation
		}
		if IsTaskOutcome(outcome) {
			metaObj["task_outcome"] = outcome
			metaObj["task_outcome_confirmed"] = true
		}
		if sourceRecordingID != nil {
			metaObj["source_recording_id"] = strings.TrimSpace(*sourceRecordingID)
			metaObj["source_recording_id_confirmed"] = true
		} else {
			metaObj["source_recording_id"] = sanitizePreviousSourceRecordingID(metaObj["source_recording_id"], rec, hasRec)
			metaObj["source_recording_id_confirmed"] = true
		}
		if len(metaObj) == 0 {
			return nil
		}
		metaBytes, err := jsonMarshalNoEscapeIndent(metaObj)
		if err != nil {
			return err
		}
		metaBytes = append(metaBytes, '\n')
		return AtomicWriteFile(metaPath, metaBytes, 0o600)
	})
}

// SaveManualReviewMetadataRequest 描述手动质检写入本地 meta.json 与 qc_record.json 的参数（对齐 exe metadata.cjs）
type SaveManualReviewMetadataRequest struct {
	Store             *statsdb.Store
	RecoveryRoot      string
	Row               EpisodeRow
	Decision          string           // pass 或 fail
	Task              *CloudTask       // 可选：匹配到的云端任务（fail 时允许为 nil）
	EnvID             string           // 可选：场景编号（fail 时允许为空）
	OperatorID        string           // 采集员编号
	User              CloudUser        // 当前质检员账号
	Timing            *RecordingTiming // 可选：采集起止时间（fail 时允许为 nil）
	Defaults          json.RawMessage  // 可选：云端固定元数据默认值
	StartedAt         string           // 可选：前端开始质检时间 ISO8601
	TaskVariation     *string          // 可选：任务变化与采集物品说明（覆盖写入 meta.json；nil 表示保留原值）
	TaskOutcome       string           // 必填：任务结果（Success / Failure / Recovered）
	SourceRecordingID *string          // 可选：切分录制的源录制编号（nil 表示保留合法原值并清洗非法旧值）
}

// SaveManualReviewMetadata 在手动质检流程中备份并原子写入 meta.json 与 qc_record.json
func SaveManualReviewMetadata(req SaveManualReviewMetadataRequest) (EpisodeMetadataBundle, error) {
	var result EpisodeMetadataBundle
	if req.Decision != "pass" && req.Decision != "fail" {
		return result, fmt.Errorf("无效的质检结果：%s", req.Decision)
	}
	err := exclusiveEpisodeMeta(req.Row.Directory, func() error {
		if err := restoreMetadataJournal(req.Store, req.RecoveryRoot, req.Row.Directory); err != nil {
			return err
		}
		prevMetaRaw, err := readJSONObjectBytes(filepath.Join(req.Row.Directory, metaJSONFile))
		if err != nil {
			return err
		}
		prevRecRaw, err := readJSONObjectBytes(filepath.Join(req.Row.Directory, qcRecordFile))
		if err != nil {
			return err
		}

		prevObj := make(map[string]any)
		if len(prevMetaRaw) > 0 {
			_ = json.Unmarshal(prevMetaRaw, &prevObj)
		}
		if req.Decision == "pass" && isOperatorConsentDenied(prevObj) {
			return fmt.Errorf("原始录制标明操作员未同意，请先核对采集记录。")
		}
		metaObj := cloneJSONValue(prevObj).(map[string]any)
		defaultsObj := defaultFixedMetadata()
		if len(req.Defaults) > 0 {
			cloudDefaults := make(map[string]any)
			if err := json.Unmarshal(req.Defaults, &cloudDefaults); err == nil {
				maps.Copy(defaultsObj, cloudDefaults)
			}
		}
		maps.Copy(metaObj, defaultsObj)

		var tID, scene, lbl, instr string
		if req.Task != nil {
			tID = taskIdent(*req.Task)
			scene = req.Task.SceneName
			if scene == "" {
				scene = req.Task.SceneNameAlt
			}
			lbl = taskLabel(*req.Task)
			instr = req.Task.Instruction
		}
		directoryName := filepath.Base(filepath.ToSlash(req.Row.Directory))
		rec, hasRec := resolveRecordingFromRow(directoryName, req.Row)
		applyProtectedDeviceAndConsentFields(metaObj, prevObj, defaultsObj, rec, hasRec)
		metaObj["episode-uuid"] = directoryName

		if req.SourceRecordingID != nil {
			src := strings.TrimSpace(*req.SourceRecordingID)
			if src != "" {
				if _, ok := ParseRecordingName(src); !ok || (hasRec && src == rec.ID) {
					return fmt.Errorf("源录制编号应填写切分前录制的完整编号。")
				}
			}
			metaObj["source_recording_id"] = src
			metaObj["source_recording_id_confirmed"] = true
		} else {
			metaObj["source_recording_id"] = sanitizePreviousSourceRecordingID(prevObj["source_recording_id"], rec, hasRec)
			metaObj["source_recording_id_confirmed"] = true
		}

		reqOutcome := strings.TrimSpace(req.TaskOutcome)
		if reqOutcome != "" && !IsTaskOutcome(reqOutcome) {
			return fmt.Errorf("任务结果只能是 Success、Failure 或 Recovered。")
		}
		outcome := reqOutcome
		if outcome == "" {
			if prevOutcome, ok := prevObj["task_outcome"].(string); ok {
				outcome = strings.TrimSpace(prevOutcome)
			}
		}
		if IsTaskOutcome(outcome) {
			metaObj["task_outcome"] = outcome
		}
		if IsTaskOutcome(reqOutcome) {
			metaObj["task_outcome_confirmed"] = true
		}
		if tID != "" {
			metaObj["task-id"] = tID
		}
		if req.EnvID != "" {
			metaObj["environment-id"] = req.EnvID
		}
		if scene != "" {
			metaObj["scene_name"] = scene
		}
		opID := strings.TrimSpace(req.OperatorID)
		if opID == "" {
			opID = strings.TrimSpace(req.User.Username)
		}
		if _, exists := metaObj["operator-id"]; !exists || strings.TrimSpace(fmt.Sprint(metaObj["operator-id"])) == "" {
			if opID != "" {
				metaObj["operator-id"] = opID
			}
		}
		if req.Timing != nil {
			metaObj["start_time_unix"] = req.Timing.StartTimeUnix
			metaObj["end_time_unix"] = req.Timing.EndTimeUnix
			metaObj["collection_duration_seconds"] = req.Timing.DurationSeconds
		}
		if req.TaskVariation != nil {
			variation, verr := normalizeTaskVariation(*req.TaskVariation)
			if verr != nil {
				return verr
			}
			metaObj["task_variation"] = variation
		} else if _, exists := metaObj["task_variation"]; !exists {
			metaObj["task_variation"] = ""
		}
		if lbl != "" {
			metaObj["task_name"] = lbl
		}
		if instr != "" {
			metaObj["task_instruction"] = instr
		}
		if _, exists := metaObj["collector"]; !exists && (opID != "" || req.User.Supplier != "") {
			metaObj["collector"] = map[string]any{
				"username": opID,
				"supplier": req.User.Supplier,
			}
		}
		if _, exists := metaObj["collection_items"]; !exists {
			metaObj["collection_items"] = []any{}
		}

		now := time.Now().UTC()
		nowISO := now.Format(time.RFC3339Nano)
		recObj := make(map[string]any)
		if len(prevRecRaw) > 0 {
			_ = json.Unmarshal(prevRecRaw, &recObj)
		}
		startedAt := strings.TrimSpace(req.StartedAt)
		if startedAt == "" {
			if v, ok := recObj["inspection_started_at"].(string); ok && strings.TrimSpace(v) != "" {
				startedAt = strings.TrimSpace(v)
			}
		}
		// 避免 startedAt 缺失、格式异常或与 endedAt 间隔不足 1 秒导致云端判定为 0 秒质检记录
		if parsed, perr := time.Parse(time.RFC3339Nano, startedAt); perr != nil || now.Sub(parsed) < time.Second {
			startedAt = now.Add(-time.Second).Format(time.RFC3339Nano)
		}
		delete(recObj, "acceptance_method")
		recObj["schema_version"] = "1.0.0"
		recObj["episode_uuid"] = metaObj["episode-uuid"]
		recObj["status"] = req.Decision
		recObj["inspection_started_at"] = startedAt
		recObj["inspection_updated_at"] = nowISO
		recObj["inspection_ended_at"] = nowISO
		if req.Timing != nil {
			recObj["start_time_unix"] = req.Timing.StartTimeUnix
			recObj["end_time_unix"] = req.Timing.EndTimeUnix
			recObj["start_time_ns"] = req.Timing.StartTimeNs
			recObj["end_time_ns"] = req.Timing.EndTimeNs
			recObj["collection_duration_seconds"] = req.Timing.DurationSeconds
			recObj["timing_source"] = req.Timing.Source
		} else {
			recObj["start_time_unix"] = nil
			recObj["end_time_unix"] = nil
			recObj["start_time_ns"] = nil
			recObj["end_time_ns"] = nil
			recObj["collection_duration_seconds"] = nil
			recObj["timing_source"] = nil
		}
		incomplete := make([]string, 0, 3)
		if req.Timing == nil {
			incomplete = append(incomplete, "collection_timing")
		}
		if req.Task == nil {
			incomplete = append(incomplete, "task")
		}
		if strings.TrimSpace(fmt.Sprint(metaObj["environment-id"])) == "" || metaObj["environment-id"] == nil {
			incomplete = append(incomplete, "environment-id")
		}
		recObj["incomplete_fields"] = incomplete
		if req.User.Username != "" {
			insp := map[string]any{
				"username": req.User.Username,
				"supplier": req.User.Supplier,
			}
			if req.User.ID != "" {
				insp["id"] = req.User.ID
			}
			recObj["inspector"] = insp
		}
		if col, ok := metaObj["collector"]; ok {
			recObj["collector"] = col
		}
		if tID != "" {
			recObj["task_id"] = tID
		} else if existingTID, ok := metaObj["task-id"].(string); ok && existingTID != "" {
			recObj["task_id"] = existingTID
		}
		recObj["selected_items"] = metaObj["collection_items"]
		recObj["source_recording_id"] = metaObj["source_recording_id"]
		if outcome, ok := metaObj["task_outcome"].(string); ok && IsTaskOutcome(outcome) {
			recObj["task_outcome"] = outcome
		}

		metaBytes, err := jsonMarshalNoEscapeIndent(metaObj)
		if err != nil {
			return err
		}
		metaBytes = append(metaBytes, '\n')
		recBytes, err := jsonMarshalNoEscapeIndent(recObj)
		if err != nil {
			return err
		}
		recBytes = append(recBytes, '\n')

		if len(prevMetaRaw) > 0 {
			if err := ensureMetadataBackup(req.Store, req.RecoveryRoot, req.Row.Directory); err != nil {
				return err
			}
		}

		var summary QCRecordSummary
		_ = json.Unmarshal(recBytes, &summary)
		summary.Raw = recBytes
		var timingCopy *RecordingTiming
		if req.Timing != nil {
			tc := *req.Timing
			timingCopy = &tc
		}
		finalTaskID := tID
		if finalTaskID == "" {
			if existingTID, ok := metaObj["task-id"].(string); ok {
				finalTaskID = existingTID
			}
		}
		finalEnvID := req.EnvID
		if finalEnvID == "" {
			if existingEnv, ok := metaObj["environment-id"].(string); ok {
				finalEnvID = existingEnv
			}
		}
		result = EpisodeMetadataBundle{
			Meta:       bytes.TrimSpace(metaBytes),
			Inspection: &summary,
			Timing:     timingCopy,
			TaskID:     finalTaskID,
			EnvID:      finalEnvID,
			OperatorID: opID,
			EpisodeID:  fmt.Sprint(metaObj["episode-uuid"]),
		}
		return saveMetadataPair(req.Store, req.RecoveryRoot, req.Row.Directory, metaBytes, recBytes)
	})
	return result, err
}

// RestoreMetadataRequest 描述 RESUME_METADATA_MISMATCH 时按云端原始元数据修复的参数
type RestoreMetadataRequest struct {
	Store     *statsdb.Store
	Directory string
	MetaRaw   json.RawMessage
	Expected  *ManifestEntry
	ReviewID  string
	Fields    []string
}

func randomUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func ensureCloudRecoveryDir(directory string) (string, error) {
	folder := filepath.Join(directory, ".qc-cloud-recovery")
	info, err := os.Lstat(folder)
	if err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("元数据备份目录无效")
		}
		return folder, nil
	}
	if !os.IsNotExist(err) {
		return "", err
	}
	if err := os.MkdirAll(folder, 0o700); err != nil {
		return "", err
	}
	return folder, nil
}

// RestoreCloudMetadata 备份本地 meta.json 后覆盖为云端原合格记录并写审计日志
func RestoreCloudMetadata(req RestoreMetadataRequest) error {
	metaFile := filepath.Join(req.Directory, metaJSONFile)
	if _, err := RegularFileInfo(metaFile); err != nil {
		return err
	}
	orig, err := os.ReadFile(metaFile)
	if err != nil {
		return err
	}
	origSum := sha256.Sum256(orig)
	origHex := hex.EncodeToString(origSum[:])
	if req.Expected == nil || int64(len(orig)) != req.Expected.Size || origHex != req.Expected.SHA256 {
		return fmt.Errorf("修复前 meta.json 已发生变化，请重试")
	}

	folder, err := ensureCloudRecoveryDir(req.Directory)
	if err != nil {
		return err
	}
	backupPath := filepath.Join(folder, fmt.Sprintf("meta-%s.json", origHex))
	if err := DurableCreateFile(backupPath, orig, 0o600); err != nil {
		if _, statErr := RegularFileInfo(backupPath); statErr != nil {
			return statErr
		}
		existing, rerr := os.ReadFile(backupPath)
		if rerr != nil || !bytes.Equal(existing, orig) {
			return fmt.Errorf("元数据备份校验失败")
		}
	}

	var pretty any
	if err := json.Unmarshal(req.MetaRaw, &pretty); err != nil {
		return err
	}
	newBytes, err := jsonMarshalNoEscapeIndent(pretty)
	if err != nil {
		return err
	}
	newBytes = append(newBytes, '\n')

	current, err := os.ReadFile(metaFile)
	if err != nil || !bytes.Equal(current, orig) {
		return fmt.Errorf("备份期间 meta.json 已发生变化，请重试")
	}
	if err := AtomicWriteFile(metaFile, newBytes, 0o600); err != nil {
		return err
	}
	afterSum := sha256.Sum256(newBytes)
	audit := struct {
		At           string   `json:"at"`
		ReviewID     string   `json:"reviewId"`
		Fields       []string `json:"fields"`
		Source       string   `json:"source"`
		BeforeSHA256 string   `json:"beforeSha256"`
		AfterSHA256  string   `json:"afterSha256"`
		Backup       string   `json:"backup"`
	}{
		At:           time.Now().UTC().Format(time.RFC3339Nano),
		ReviewID:     req.ReviewID,
		Fields:       req.Fields,
		Source:       "cloud-original-pass-review",
		BeforeSHA256: origHex,
		AfterSHA256:  hex.EncodeToString(afterSum[:]),
		Backup:       filepath.Base(backupPath),
	}
	auditBytes, _ := jsonMarshalNoEscapeIndent(audit)
	auditBytes = append(auditBytes, '\n')
	if req.Store != nil {
		_, _ = req.Store.SaveUploadMetadataBackup(statsdb.UploadMetadataBackupRecord{
			EpisodeID:      filepath.Base(req.Directory),
			DirectoryHash:  directorySHA256(req.Directory),
			BackupKind:     "cloud_meta_recovery",
			Status:         "saved",
			ReviewID:       req.ReviewID,
			BeforeMetaJSON: string(orig),
			AfterMetaJSON:  string(newBytes),
			AuditJSON:      string(auditBytes),
		})
	}
	return DurableCreateFile(filepath.Join(folder, fmt.Sprintf("recovery-%s.json", randomUUIDv4())), auditBytes, 0o600)
}

// RestoreQualityRequest 描述按云端质检记录恢复本地 meta.json、qc_record.json 与质检标记的参数
type RestoreQualityRequest struct {
	Store        *statsdb.Store
	RecoveryRoot string
	Directory    string
	Reference    CloudQualityReference
	Manifest     []ManifestEntry
}

// RestoreCloudQuality 校验并恢复云端质检记录及本地状态标记
func RestoreCloudQuality(req RestoreQualityRequest) error {
	var metaInfo struct {
		EpisodeUUID string `json:"episode-uuid"`
	}
	var inspInfo struct {
		EpisodeUUID string `json:"episode_uuid"`
		Status      string `json:"status"`
	}
	_ = json.Unmarshal(req.Reference.Meta, &metaInfo)
	_ = json.Unmarshal(req.Reference.Inspection, &inspInfo)

	baseName := filepath.Base(req.Directory)
	if req.Reference.Kind != "cloud-quality-record" ||
		metaInfo.EpisodeUUID != baseName ||
		inspInfo.EpisodeUUID != baseName ||
		(inspInfo.Status != "pass" && inspInfo.Status != "fail" && inspInfo.Status != "pending") ||
		req.Reference.Review.Status != inspInfo.Status {
		return fmt.Errorf("云端质检恢复信息无效")
	}

	folder, err := ensureCloudRecoveryDir(req.Directory)
	if err != nil {
		return err
	}

	manifestMap := make(map[string]ManifestEntry, len(req.Manifest))
	for _, m := range req.Manifest {
		manifestMap[m.Path] = m
	}

	type origSnapshot struct {
		name  string
		bytes []byte
	}
	var originals []origSnapshot
	type backupAudit struct {
		Name   string  `json:"name"`
		SHA256 *string `json:"sha256"`
	}
	var audits []backupAudit

	for _, name := range []string{metaJSONFile, qcRecordFile} {
		fPath := filepath.Join(req.Directory, name)
		if _, err := RegularFileInfo(fPath); err != nil {
			return err
		}
		var raw []byte
		raw, rerr := os.ReadFile(fPath)
		if rerr != nil {
			if !os.IsNotExist(rerr) {
				return rerr
			}
			raw = nil
		}
		exp, hasExp := manifestMap[name]
		if hasExp {
			if raw == nil || int64(len(raw)) != exp.Size {
				return fmt.Errorf("%s 在云端核对期间发生变化，请重试", name)
			}
			sum := sha256.Sum256(raw)
			if hex.EncodeToString(sum[:]) != exp.SHA256 {
				return fmt.Errorf("%s 在云端核对期间发生变化，请重试", name)
			}
		} else if raw != nil {
			return fmt.Errorf("%s 在云端核对期间发生变化，请重试", name)
		}

		if raw != nil {
			sum := sha256.Sum256(raw)
			hexSum := hex.EncodeToString(sum[:])
			audits = append(audits, backupAudit{Name: name, SHA256: &hexSum})
			backupPath := filepath.Join(folder, fmt.Sprintf("%s-%s.json", strings.TrimSuffix(name, ".json"), hexSum))
			if err := DurableCreateFile(backupPath, raw, 0o600); err != nil {
				if _, sErr := RegularFileInfo(backupPath); sErr != nil {
					return sErr
				}
				existing, err2 := os.ReadFile(backupPath)
				if err2 != nil || !bytes.Equal(existing, raw) {
					return fmt.Errorf("原质检文件备份校验失败")
				}
			}
		} else {
			audits = append(audits, backupAudit{Name: name, SHA256: nil})
		}
		originals = append(originals, origSnapshot{name: name, bytes: raw})
	}

	for _, orig := range originals {
		cur, rerr := os.ReadFile(filepath.Join(req.Directory, orig.name))
		if rerr != nil {
			if os.IsNotExist(rerr) && orig.bytes == nil {
				continue
			}
			return fmt.Errorf("质检文件已改变，请重试云端恢复")
		}
		if orig.bytes == nil || !bytes.Equal(cur, orig.bytes) {
			return fmt.Errorf("质检文件已改变，请重试云端恢复")
		}
	}

	var metaAny, inspAny any
	if err := json.Unmarshal(req.Reference.Meta, &metaAny); err != nil {
		return err
	}
	if err := json.Unmarshal(req.Reference.Inspection, &inspAny); err != nil {
		return err
	}
	metaBytes, err := jsonMarshalNoEscapeIndent(metaAny)
	if err != nil {
		return err
	}
	metaBytes = append(metaBytes, '\n')
	inspBytes, err := jsonMarshalNoEscapeIndent(inspAny)
	if err != nil {
		return err
	}
	inspBytes = append(inspBytes, '\n')

	if err := exclusiveEpisodeMeta(req.Directory, func() error {
		if err := restoreMetadataJournal(req.Store, req.RecoveryRoot, req.Directory); err != nil {
			return err
		}
		return saveMetadataPair(req.Store, req.RecoveryRoot, req.Directory, metaBytes, inspBytes)
	}); err != nil {
		return err
	}
	if err := WriteEpisodeStatus(req.Directory, inspInfo.Status); err != nil {
		return err
	}

	auditObj := struct {
		At       string        `json:"at"`
		Source   string        `json:"source"`
		ReviewID string        `json:"reviewId"`
		Status   string        `json:"status"`
		Backups  []backupAudit `json:"backups"`
	}{
		At:       time.Now().UTC().Format(time.RFC3339Nano),
		Source:   "cloud-quality-record",
		ReviewID: req.Reference.Review.ID,
		Status:   inspInfo.Status,
		Backups:  audits,
	}
	auditBytes, _ := jsonMarshalNoEscapeIndent(auditObj)
	auditBytes = append(auditBytes, '\n')
	if req.Store != nil {
		var beforeMeta, beforeQC string
		for _, o := range originals {
			if o.name == metaJSONFile && o.bytes != nil {
				beforeMeta = string(o.bytes)
			}
			if o.name == qcRecordFile && o.bytes != nil {
				beforeQC = string(o.bytes)
			}
		}
		_, _ = req.Store.SaveUploadMetadataBackup(statsdb.UploadMetadataBackupRecord{
			EpisodeID:      filepath.Base(req.Directory),
			DirectoryHash:  directorySHA256(req.Directory),
			BackupKind:     "cloud_quality_recovery",
			Status:         "saved",
			ReviewID:       req.Reference.Review.ID,
			BeforeMetaJSON: beforeMeta,
			BeforeQCJSON:   beforeQC,
			AfterMetaJSON:  string(metaBytes),
			AfterQCJSON:    string(inspBytes),
			AuditJSON:      string(auditBytes),
		})
	}
	return DurableCreateFile(filepath.Join(folder, fmt.Sprintf("quality-recovery-%s.json", randomUUIDv4())), auditBytes, 0o600)
}
