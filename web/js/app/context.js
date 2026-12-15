/**
 * 应用共享状态、固定配置与 DOM 引用。
 * 所有应用控制器共用同一份状态，避免重复查询页面元素。
 */

export const STATUS_LABELS = {
  ok: "正常",
  missing_fin: "缺失 FIN",
  multi_fin: "多 FIN 告警",
  invalid_mcap: "MCAP 异常",
  no_video_topic: "无视频 Topic"
};

export const LEVEL_LABELS = {
  root: "合集层",
  batch: "任务层",
  item: "单条层",
  multi: "多路径"
};

export const QC_LABELS = {
  pass: "合格",
  fail: "不合格",
  pending: "待质检"
};

export const OP_SOURCE_LABELS = {
  disk_schedule: "磁盘排班",
  db_schedule: "库内排班",
  dir_suffix: "目录后缀",
  unassigned: "未分配"
};

export const state = {
  activeTab: "scan", // scan | stats
  scanResult: null,
  scanMetricsCache: null,
  paths: [],
  filterMode: "all", // all | ok | error
  detailStatusFilter: "", // "" | ok | missing_fin | multi_fin | invalid_mcap | no_video_topic
  detailQcFilter: "", // "" | pass | fail | pending
  detailUploadFilter: "", // "" | yes | no
  detailDurationSort: "", // "" | "ascending" | "descending"
  overviewSort: { key: "", direction: "" }, // key: "" | "passRate" | "duration"
  durationMinSeconds: "",
  durationMaxSeconds: "",
  selectedGroupName: null,
  selectedGroupOperatorCode: null,
  dirBrowseCurrent: "",
  dirBrowseParent: "",
  dirBrowseIsRoot: true,
  dirBrowsePurpose: "scan", // scan | stats_ingest
  pendingDelete: null,
  shutdownInProgress: false,
  statsLoadedOnce: false,
  statsFilter: {
    dateFrom: "",
    dateTo: "",
    operatorCode: "",
    taskCode: "",
    qcStatus: "",
    scanStatus: "",
    uploaded: "",
    keyword: "",
    onlyUncovered: false
  },
  statsPage: 1,
  statsPageSize: 20,
  statsSortBy: "operate_time",
  statsSortOrder: "desc",
  statsTotalEpisodes: 0,
  scheduleRows: []
};

export const el = {
  envBadge: document.getElementById("envBadge"),
  exitBtn: document.getElementById("exitBtn"),
  shutdownDialog: document.getElementById("shutdownDialog"),
  shutdownError: document.getElementById("shutdownError"),
  shutdownConfirmBtn: document.getElementById("shutdownConfirmBtn"),
  shutdownOverlay: document.getElementById("shutdownOverlay"),
  scanForm: document.getElementById("scanForm"),
  pathTags: document.getElementById("pathTags"),
  clearPathsBtn: document.getElementById("clearPathsBtn"),
  browseBtn: document.getElementById("browseBtn"),
  scanBtn: document.getElementById("scanBtn"),
  minDurationInput: document.getElementById("minDurationInput"),
  maxDurationInput: document.getElementById("maxDurationInput"),
  clearDurationFilterBtn: document.getElementById("clearDurationFilterBtn"),
  filterAllBtn: document.getElementById("filterAllBtn"),
  filterOkBtn: document.getElementById("filterOkBtn"),
  filterErrBtn: document.getElementById("filterErrBtn"),
  detailStatusFilter: document.getElementById("detailStatusFilter"),
  detailQcFilter: document.getElementById("detailQcFilter"),
  detailUploadFilter: document.getElementById("detailUploadFilter"),
  countAll: document.getElementById("countAll"),
  countOk: document.getElementById("countOk"),
  countErr: document.getElementById("countErr"),
  errorBanner: document.getElementById("errorBanner"),
  statusNotice: document.getElementById("statusNotice"),
  scheduleWarningBanner: document.getElementById("scheduleWarningBanner"),
  summarySection: document.getElementById("summarySection"),
  sumDurationMain: document.getElementById("sumDurationMain"),
  sumDurationSub: document.getElementById("sumDurationSub"),
  sumLevelText: document.getElementById("sumLevelText"),
  sumScanMeta: document.getElementById("sumScanMeta"),
  sumOkCount: document.getElementById("sumOkCount"),
  sumFramesText: document.getElementById("sumFramesText"),
  anomalyCard: document.getElementById("anomalyCard"),
  sumErrCount: document.getElementById("sumErrCount"),
  sumErrHint: document.getElementById("sumErrHint"),
  emptyState: document.getElementById("emptyState"),
  groupOverviewContainer: document.getElementById("groupOverviewContainer"),
  detailPanel: document.getElementById("detailPanel"),
  detailHeadingText: document.getElementById("detailHeadingText"),
  clearGroupBtn: document.getElementById("clearGroupBtn"),
  sortStatus: document.getElementById("sortStatus"),
  detailTableContainer: document.getElementById("detailTableContainer"),
  dirDialog: document.getElementById("dirDialog"),
  dirRootsBtn: document.getElementById("dirRootsBtn"),
  dirUpBtn: document.getElementById("dirUpBtn"),
  dirCurrentPath: document.getElementById("dirCurrentPath"),
  dirError: document.getElementById("dirError"),
  dirList: document.getElementById("dirList"),
  dirConfirmBtn: document.getElementById("dirConfirmBtn"),
  deleteDialog: document.getElementById("deleteDialog"),
  deleteItemName: document.getElementById("deleteItemName"),
  deleteItemPath: document.getElementById("deleteItemPath"),
  deleteItemInfo: document.getElementById("deleteItemInfo"),
  deleteError: document.getElementById("deleteError"),
  deleteCancelBtn: document.getElementById("deleteCancelBtn"),
  deleteConfirmBtn: document.getElementById("deleteConfirmBtn"),
  videoDialog: document.getElementById("videoDialog"),
  videoTitle: document.getElementById("videoTitle"),
  videoPlayer: document.getElementById("videoPlayer"),
  videoImage: document.getElementById("videoImage"),
  videoStatus: document.getElementById("videoStatus"),
  tabScanBtn: document.getElementById("tabScanBtn"),
  tabStatsBtn: document.getElementById("tabStatsBtn"),
  savedCountBadge: document.getElementById("savedCountBadge"),
  scanPanel: document.getElementById("scanPanel"),
  statsPanel: document.getElementById("statsPanel"),
  autoFailToggle: document.getElementById("autoFailToggle"),
  saveToDbToggle: document.getElementById("saveToDbToggle"),
  statsIngestBtn: document.getElementById("statsIngestBtn"),
  openScheduleBtn: document.getElementById("openScheduleBtn"),
  refreshStatsBtn: document.getElementById("refreshStatsBtn"),
  dbPathNote: document.getElementById("dbPathNote"),
  exportExcelBtn: document.getElementById("exportExcelBtn"),
  statsFilterForm: document.getElementById("statsFilterForm"),
  statsDateFrom: document.getElementById("statsDateFrom"),
  statsDateTo: document.getElementById("statsDateTo"),
  statsOperatorSelect: document.getElementById("statsOperatorSelect"),
  statsTaskSelect: document.getElementById("statsTaskSelect"),
  statsQcSelect: document.getElementById("statsQcSelect"),
  statsScanStatusSelect: document.getElementById("statsScanStatusSelect"),
  statsUploadedSelect: document.getElementById("statsUploadedSelect"),
  statsKeywordInput: document.getElementById("statsKeywordInput"),
  statsResetFilterBtn: document.getElementById("statsResetFilterBtn"),
  statsErrorBanner: document.getElementById("statsErrorBanner"),
  statsNoticeBanner: document.getElementById("statsNoticeBanner"),
  statsScheduleWarnBanner: document.getElementById("statsScheduleWarnBanner"),
  kpiTotalDuration: document.getElementById("kpiTotalDuration"),
  kpiTotalSub: document.getElementById("kpiTotalSub"),
  kpiPassDuration: document.getElementById("kpiPassDuration"),
  kpiPassSub: document.getElementById("kpiPassSub"),
  kpiFailDuration: document.getElementById("kpiFailDuration"),
  kpiFailSub: document.getElementById("kpiFailSub"),
  kpiPendingDuration: document.getElementById("kpiPendingDuration"),
  kpiPendingSub: document.getElementById("kpiPendingSub"),
  kpiUploadedDuration: document.getElementById("kpiUploadedDuration"),
  kpiUploadedSub: document.getElementById("kpiUploadedSub"),
  clearOperatorDrillBtn: document.getElementById("clearOperatorDrillBtn"),
  operatorsSummaryContainer: document.getElementById("operatorsSummaryContainer"),
  statsEpisodesHeading: document.getElementById("statsEpisodesHeading"),
  statsSortSelect: document.getElementById("statsSortSelect"),
  statsEpisodesContainer: document.getElementById("statsEpisodesContainer"),
  episodesPagination: document.getElementById("episodesPagination"),
  episodesPageInfo: document.getElementById("episodesPageInfo"),
  epPrevPageBtn: document.getElementById("epPrevPageBtn"),
  epNextPageBtn: document.getElementById("epNextPageBtn"),
  episodeDetailDialog: document.getElementById("episodeDetailDialog"),
  epDetailTitle: document.getElementById("epDetailTitle"),
  epDetailBody: document.getElementById("epDetailBody"),
  scheduleDialog: document.getElementById("scheduleDialog"),
  scheduleFilePathInput: document.getElementById("scheduleFilePathInput"),
  importScheduleFileBtn: document.getElementById("importScheduleFileBtn"),
  scheduleTextInput: document.getElementById("scheduleTextInput"),
  importScheduleTextBtn: document.getElementById("importScheduleTextBtn"),
  addScheduleRowBtn: document.getElementById("addScheduleRowBtn"),
  scheduleRowsBody: document.getElementById("scheduleRowsBody"),
  scheduleError: document.getElementById("scheduleError"),
  saveScheduleBtn: document.getElementById("saveScheduleBtn")
};
