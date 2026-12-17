/* global GESI, SpreadsheetApp, Logger, UrlFetchApp, Utilities, LockService, PropertiesService, ScriptApp, 
  getMasterBatchFromControlTable, withSheetLock, getOrCreateSheet, 
cacheAllCorporateAssetsTrigger, triggerLedgerImportCycle, fuzAPI, _fetchProcessedLootData, 
runLootLedgerDelta, Ledger_Import_CorpJournal, syncContracts, runIndustryLedgerPhase,
  runLootDeltaPhase, runContractLedgerPhase,  LoggerEx, writeDataToSheet, guardedSheetTransaction, atomicSwapAndFlush, deleteTriggersByName, pauseSheet, wakeUpSheet, prepareTempSheet */

// Global variable to track recursion depth for this lock type
var EXECUTION_LOCK_DEPTH_TRY = 0;
var EXECUTION_LOCK_DEPTH_WAIT = 0;

var LOCK_TIMEOUT_MS = 5000;
var LOCK_WAIT_TIMEOUT_MS = 30000;

const finalSheetName = 'Market_Data_Raw';
const tempSheetName = 'Market_Data_Temp';
const MARKET_NAMED_RANGE = 'NR_MARKET_DATA';
const RETRY_DELAY_MS = 30 * 1000;
const PROP_KEY_FINALIZER_STEP = 'marketDataFinalizeStep';

const STATE_FLAGS = {
  NEW_RUN: 'NEW_RUN',
  PROCESSING: 'PROCESSING',
  FINALIZING: 'FINALIZING'
};

const STANDARD_INTERVAL = 3600000; // 60m default
const STANDARD_SHORT_INTERVAL = 3000000; //50 mins
const JOB_QUEUE = [
  { name: 'cacheAllCorporateAssetsTrigger', interval: STANDARD_SHORT_INTERVAL, heavyweight: true },
  { name: 'TransactionsAndJournalSync', interval: STANDARD_INTERVAL, heavyweight: false },

  // Massive API fetching and ledger writing - isolate to its own tick
  { name: 'runIndustryLedgerPhase', interval: STANDARD_INTERVAL, heavyweight: true },

  { name: 'runLootDeltaPhase', interval: STANDARD_INTERVAL * 4, heavyweight: false },

  // Massive array math and sheet writing - isolate to its own tick
  { name: 'runUnifiedTycoonPipeline', interval: STANDARD_INTERVAL, heavyweight: true },

  { name: 'syncCorpBlueprintsV12', interval: STANDARD_INTERVAL, heavyweight: false },

  // Daily cleanup routines handle huge datasets, safer to isolate them
  { name: 'runMaterialLedgerMaintenance', interval: 86400000, heavyweight: true },
  { name: 'runSalesLedgerMaintenance', interval: 86400000, heavyweight: true }
  //{ name: 'runDowntimeMaintenance', interval: 86400000, heavyweight: true }
];

function ensureMaintenanceJitter() {
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const NOW_MS = Date.now();

  // 12 hours in milliseconds
  const TWELVE_HOURS_MS = 12 * 60 * 60 * 1000;

  // Stagger Material Ledger Maintenance if never set
  const matKey = 'LAST_RUN_runMaterialLedgerMaintenance';
  if (!SCRIPT_PROP.getProperty(matKey)) {
    // Set last run to 24h ago minus a random offset up to 24h
    const randomOffset = Math.floor(Math.random() * 86400000);
    SCRIPT_PROP.setProperty(matKey, (NOW_MS - randomOffset).toString());
  }

  // Stagger Sales Ledger Maintenance, ensuring it's offset by roughly 12 hours from Material
  const salesKey = 'LAST_RUN_runSalesLedgerMaintenance';
  if (!SCRIPT_PROP.getProperty(salesKey)) {
    const matLastRun = parseInt(SCRIPT_PROP.getProperty(matKey), 10);
    // Place sales roughly 12 hours away from material ledger
    const staggeredTime = matLastRun - TWELVE_HOURS_MS + (Math.random() * 3600000); // 12h +/- 30m jitter
    SCRIPT_PROP.setProperty(salesKey, staggeredTime.toString());
  }
}

/**
 * Generates a clean console report showing exactly when all systems
 * are scheduled to trigger next based on current Script Properties.
 */
function reportOrchestratorTimes() {
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const now = new Date().getTime();

  // Helper to format milliseconds into a readable countdown
  function formatTime(targetMs) {
    const diff = targetMs - now;
    if (diff <= 0) return "Ready (Will fire next tick)";

    const hours = Math.floor(diff / 3600000);
    const mins = Math.floor((diff % 3600000) / 60000);
    const secs = Math.floor((diff % 60000) / 1000);

    if (hours > 0) return `${hours}h ${mins}m ${secs}s`;
    return `${mins}m ${secs}s`;
  }

  console.log("========== ORCHESTRATOR DASHBOARD ==========");
  console.log(`Global System State : ${SCRIPT_PROP.getProperty('GLOBAL_SYSTEM_STATE') || 'RUNNING'}`);
  console.log("--------------------------------------------");

  // --- MARKET DATA ENGINE ---
  const marketStep = SCRIPT_PROP.getProperty('marketDataJobStep') || 'IDLE';
  const marketLastRun = parseInt(SCRIPT_PROP.getProperty('MARKET_DATA_LAST_RUN_TS') || '0', 10);
  const marketCooldown = parseInt(SCRIPT_PROP.getProperty('MARKET_COOLDOWN') || '0', 10);
  const marketLease = parseInt(SCRIPT_PROP.getProperty('marketDataJobLeaseUntil') || '0', 10);
  const nextMarketCycle = marketLastRun + (30 * 60 * 1000); // 30 mins

  console.log(">>> MARKET DATA ENGINE");
  console.log(`Current Step        : ${marketStep}`);

  if (marketCooldown > now) {
    console.log(`Status              : [PENALTY BOX] Cooldown lifts in ${formatTime(marketCooldown)}`);
  } else if (marketLease > now && marketStep !== 'IDLE' && marketStep !== 'NEW_RUN') {
    console.log(`Status              : [ACTIVE] Job lease expires in ${formatTime(marketLease)}`);
  } else {
    console.log(`Status              : [WAITING] Next cycle due in ${formatTime(nextMarketCycle)}`);
  }

  console.log("--------------------------------------------");

  // --- MAINTENANCE QUEUE ---
  console.log(">>> MAINTENANCE JOBS (60m Intervals)");
  const queueIndex = SCRIPT_PROP.getProperty('MAINTENANCE_QUEUE_INDEX') || '0';
  console.log(`Next Job in Queue Array Index: [${queueIndex}]`);


  JOB_QUEUE.forEach(job => {
    const lastRunTs = parseInt(SCRIPT_PROP.getProperty('LAST_RUN_' + job.name) || '0', 10);
    const nextRunTarget = lastRunTs + job.interval;

    // Check for active specific leases (if a job stalled mid-execution)
    const activeLease = parseInt(SCRIPT_PROP.getProperty(job.name + '_LEASE') || '0', 10);
    let leaseTag = "";
    if (activeLease > now) {
      leaseTag = ` (LEASED for ${formatTime(activeLease)})`;
    }

    console.log(`${job.name.padEnd(32)} : ${formatTime(nextRunTarget)}${leaseTag}`);
  });

  console.log("============================================");
}

function checkMarketEngineStatus() {
  const scriptProps = PropertiesService.getScriptProperties();
  const currentStep = scriptProps.getProperty('marketDataJobStep') || 'IDLE';
  const systemState = scriptProps.getProperty('GLOBAL_SYSTEM_STATE') || 'UNKNOWN';
  const lastRunTs = scriptProps.getProperty('MARKET_DATA_LAST_RUN_TS');

  const now = new Date().getTime();
  const cooldownMs = 30 * 60 * 1000; // 30-minute cooldown window

  let lastRunFormatted = 'Never';
  let cooldownRemainingMinutes = 0;
  let isOnCooldown = false;

  if (lastRunTs) {
    const lastRunDate = new Date(Number(lastRunTs));
    lastRunFormatted = lastRunDate.toLocaleString();
    const elapsed = now - Number(lastRunTs);
    if (elapsed < cooldownMs) {
      isOnCooldown = true;
      cooldownRemainingMinutes = Math.ceil((cooldownMs - elapsed) / 60000);
    }
  }

  console.log('=== MARKET ENGINE STATUS ===');
  console.log(`System State       : ${systemState}`);
  console.log(`Current Job Step   : ${currentStep}`);
  console.log(`Last Run Timestamp : ${lastRunFormatted}`);
  console.log(`On Cooldown        : ${isOnCooldown} (${cooldownRemainingMinutes} mins remaining)`);
  console.log('============================');
}

/**
 * Clears all Script Properties for this specific project.
 */
function clearAllScriptProperties() {
  const scriptProperties = PropertiesService.getScriptProperties();
  scriptProperties.deleteAllProperties();
  Logger.log("All Script Properties have been cleared.");
}

/**
 * Clears all User Properties (stored per user per project).
 */
function clearAllUserProperties() {
  const userProperties = PropertiesService.getUserProperties();
  userProperties.deleteAllProperties();
  Logger.log("All User Properties have been cleared.");
}



/**
 * Replaces IMPORTRANGE. Fetches static market prices via Advanced Sheets API.
 * 100% immune to openById() memory crashes and file-lock timeouts.
 */
function fetchFilteredPricesSync(ss) {
  const LOG = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('PRICE_SYNC') : console;

  // --- CONFIGURATION ---
  const SOURCE_SHEET_ID = "1L37sYZPznkNu3EJy554nmaclXQl6DpvERc_N6ans76M";
  const REMOTE_RANGE_NAME = "filtered_prices_Data";
  const TARGET_SHEET_NAME = "market price Tracker";
  const LOCAL_RANGE_NAME = "NR_MARKET_MEDIAN_DATA";

  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();

  try {
    LOG.info("Connecting to external price database via REST API...");

    let rawValues = [];
    let apiResponse = null;

    // 1. RETRY LOOP USING DIRECT REST API (Bypasses openById completely)
    for (let attempt = 1; attempt <= 3; attempt++) {
      try {
        // This is the magic bullet. Grabs JUST the data, no workbook overhead.
        apiResponse = Sheets.Spreadsheets.Values.get(SOURCE_SHEET_ID, REMOTE_RANGE_NAME);
        if (apiResponse && apiResponse.values && apiResponse.values.length > 0) {
          rawValues = apiResponse.values;
          break; // Found the data!
        }
      } catch (apiError) {
        LOG.warn(`[ATTEMPT ${attempt}] API fetch failed or busy: ${apiError.message}. Waiting 3s...`);
      }
      Utilities.sleep(3000);
    }

    if (rawValues.length === 0) {
      throw new Error(`External Named Range '${REMOTE_RANGE_NAME}' is completely empty or missing!`);
    }

    // 2. In-Memory Processing & Type Sanitization
    const dataToWrite = rawValues.filter(row => row[0] !== "" && row[0] != null).map((row, rowIndex) => {
      // Keep headers untouched, sanitize data rows
      if (rowIndex === 0) return row;

      return row.map((val, colIndex) => {
        // Leave type_id (col 0) alone
        if (colIndex === 0) return val;

        // If it's a string containing "ISK" or commas, strip them and convert to float
        if (typeof val === 'string') {
          const cleanVal = val.replace(/ISK|,/g, '').trim();
          const num = parseFloat(cleanVal);
          return isNaN(num) ? val : num;
        }
        return val;
      });
    });
    const requiredRows = dataToWrite.length;
    const requiredCols = dataToWrite[0].length;

    // Handle Empty/Header-Only State
    if (requiredRows === 1) {
      LOG.warn(`Upstream published an empty state (1 row). Is the EVE ESI Engine running? Clearing local data.`);
      let targetSheet = ss.getSheetByName(TARGET_SHEET_NAME);
      if (targetSheet) {
        const currentMax = targetSheet.getMaxRows();
        if (currentMax > 2) {
          targetSheet.getRange(2, 1, currentMax - 1, requiredCols).clearContent();
        }
      }
      return;
    }

    // 3. Prepare Target Canvas
    let targetSheet = ss.getSheetByName(TARGET_SHEET_NAME);
    if (!targetSheet) {
      targetSheet = ss.insertSheet(TARGET_SHEET_NAME);
      LOG.info(`Created new target sheet: ${TARGET_SHEET_NAME}`);
    }

    const currentRows = targetSheet.getMaxRows();
    const currentCols = targetSheet.getMaxColumns();

    // Column adjustments
    if (currentCols < requiredCols) {
      targetSheet.insertColumnsAfter(currentCols, requiredCols - currentCols);
    }

    // Row Adjustments with THRESHOLD BLOAT CONTROL
    if (currentRows < requiredRows) {
      targetSheet.insertRowsAfter(currentRows, requiredRows - currentRows);
    } else if (currentRows > requiredRows + 500) {
      const rowsToDelete = currentRows - requiredRows;
      targetSheet.deleteRows(requiredRows + 1, rowsToDelete);
      LOG.info(`[BLOAT CONTROL] Pruned ${rowsToDelete} trailing blank rows.`);
    }

    // 4. Single Batch Write
    targetSheet.clearContents();
    const finalRange = targetSheet.getRange(1, 1, requiredRows, requiredCols);
    finalRange.setValues(dataToWrite);

    // 5. Update Local Named Range
    ss.setNamedRange(LOCAL_RANGE_NAME, finalRange);
    LOG.info(`Price Sync Complete. Wrote ${requiredRows} rows.`);

  } catch (e) {
    LOG.error("Failed to sync external prices: " + e.message);
  }
}

function scheduleOneTimeTrigger(functionName, delayMs, force) {
  if (typeof functionName !== 'string' || functionName.trim() === '') {
    throw new Error("CRITICAL SCHEDULER ERROR: Invalid function name provided.");
  }

  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const systemState = SCRIPT_PROP.getProperty(GLOBAL_STATE_KEY) || 'RUNNING';

  try {
    deleteTriggersByName(functionName);

    // Exempt finalizer revival from maintenance blocking
    if (!force && systemState === 'MAINTENANCE') {
      console.warn(`Blocking trigger for ${functionName}: MAINTENANCE mode.`);
      return;
    }

    ScriptApp.newTrigger(functionName).timeBased().after(delayMs).create();
    console.log(`Created trigger for ${functionName} in ~${Math.round(delayMs / 60000)} min.`);
  } catch (e) {
    console.error(`Failed to create trigger: ${e.message}`);
  }
}

function DEBUG_REMOTE_FILE_STRUCTURE() {
  const sourceId = "1L37sYZPznkNu3EJy554nmaclXQl6DpvERc_N6ans76M";
  const sourceFile = SpreadsheetApp.openById(sourceId);
  const sheets = sourceFile.getSheets();

  console.log("Remote File Sheets:");
  sheets.forEach(s => console.log("- " + s.getName()));

  const target = sourceFile.getSheetByName("Publish_ESI_Region_market_orders");
  if (target) {
    console.log("Target Sheet Found. Data Range: " + target.getDataRange().getA1Notation());
  } else {
    console.error("Target sheet not found!");
  }
}

function syncESIRegionData(ss) {
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('REGION_SYNC') : console;
  const sourceId = "1L37sYZPznkNu3EJy554nmaclXQl6DpvERc_N6ans76M";

  const targetSheetName = "ESI_Region";
  const REMOTE_RANGE_NAME = "MarketResultESI_Region_market_orders";
  const LOCAL_RANGE_NAME = "ESI_Region_Data";

  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  const targetSheet = ss.getSheetByName(targetSheetName);

  if (!targetSheet) {
    log.warn(`Target sheet '${targetSheetName}' not found. Aborting.`);
    return false; // UPDATED: Signal failure to orchestrator
  }

  try {
    log.info("Connecting to external region database via REST API...");

    let sourceData = [];
    let apiResponse = null;

    // 1. RETRY LOOP USING DIRECT REST API
    for (let attempt = 1; attempt <= 3; attempt++) {
      try {
        apiResponse = Sheets.Spreadsheets.Values.get(sourceId, REMOTE_RANGE_NAME);
        if (apiResponse && apiResponse.values && apiResponse.values.length > 0) {
          sourceData = apiResponse.values;
          break;
        }
      } catch (apiError) {
        log.warn(`[ATTEMPT ${attempt}] API fetch failed or busy: ${apiError.message}. Waiting 3s...`);
      }
      Utilities.sleep(3000);
    }

    // SAFETY CHECK 1: If fetch failed completely, abort safely without touching existing data
    if (sourceData.length === 0) {
      log.error(`[ABORT] Failed to read Remote Named Range '${REMOTE_RANGE_NAME}'. Preserving existing local data.`);
      return false; // UPDATED: Signal failure to orchestrator
    }

    const requiredRows = sourceData.length;
    const requiredCols = sourceData[0].length;

    // SAFETY CHECK 2: If upstream sent an empty/header-only state, do NOT wipe local data
    if (requiredRows <= 1) {
      log.warn(`[ABORT] Upstream published an empty state (${requiredRows} rows). Preserving existing local data to prevent data loss.`);
      return false; // UPDATED: Signal failure to orchestrator
    }

    // --- ONLY NOW DO WE MODIFY THE SHEET (TRANSACTIONAL COMMIT) ---
    const currentRows = targetSheet.getMaxRows();
    const currentCols = targetSheet.getMaxColumns();

    // Column adjustments
    if (currentCols < requiredCols) {
      targetSheet.insertColumnsAfter(currentCols, requiredCols - currentCols);
    } else if (currentCols > requiredCols) {
      targetSheet.deleteColumns(requiredCols + 1, currentCols - requiredCols);
    }

    // Row adjustments with Threshold Bloat Control
    const frozenRows = targetSheet.getFrozenRows();
    const safeTargetRows = Math.max(requiredRows, frozenRows + 1);

    if (currentRows < safeTargetRows) {
      targetSheet.insertRowsAfter(currentRows, safeTargetRows - currentRows);
    } else if (currentRows > safeTargetRows + 500) {
      const rowsToDelete = currentRows - safeTargetRows;
      targetSheet.deleteRows(safeTargetRows + 1, rowsToDelete);
      log.info(`[BLOAT CONTROL] Pruned ${rowsToDelete} trailing blank rows from ${targetSheetName}.`);
    }

    // Safe write: Overwrite contents only after payload is verified
    targetSheet.clearContents();
    const newRange = targetSheet.getRange(1, 1, requiredRows, requiredCols);
    newRange.setValues(sourceData);

    // Update local named range
    ss.setNamedRange(LOCAL_RANGE_NAME, newRange);

    log.info(`ESI_Region: Sync Complete. Active size: ${requiredRows} rows and ${requiredCols} cols.`);
    return true; // UPDATED: Explicitly return true on complete success
  } catch (e) {
    log.error("ESI_Region Sync Error (Data preserved): " + e.message);
    return false; // UPDATED: Catch unhandled errors and signal failure
  }
}

function debugSyncCrash() {
  const sourceId = "1L37sYZPznkNu3EJy554nmaclXQl6DpvERc_N6ans76M";
  const REMOTE_RANGE_NAME = "MarketResultESI_Region_market_orders";

  Logger.log("1. Attempting to open remote spreadsheet...");
  const sourceBook = SpreadsheetApp.openById(sourceId);

  Logger.log("2. Successfully opened spreadsheet. Finding named range...");
  const remoteRange = sourceBook.getRangeByName(REMOTE_RANGE_NAME);

  if (!remoteRange) {
    Logger.log("FAILED: Named range not found!");
    return;
  }

  const numRows = remoteRange.getNumRows();
  const numCols = remoteRange.getNumColumns();
  Logger.log(`3. Found range. It is MASSIVE: ${numRows} rows by ${numCols} columns.`);

  Logger.log("4. Attempting to pull data into memory (IF IT DIES, IT DIES HERE)...");
  const data = remoteRange.getValues();

  Logger.log("5. SUCCESS: Data pulled into memory. Length: " + data.length);
}

/**
 * Dynamically updates the Named Range for the Market Orders sheet.
 * OPTIMIZED: Prevents 0-row crashes and eliminates redundant API calls.
 */
function updateMarketOrdersNamedRange(ss) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();

  const sheetName = "Publish_ESI_Region_market_orders";
  const rangeName = "Region_Radar_Table";

  const sheet = ss.getSheetByName(sheetName);
  if (!sheet) {
    console.error(`Error: Sheet '${sheetName}' not found.`);
    return;
  }

  // Prevent 0-row crash if the sheet is completely empty
  const safeLastRow = Math.max(1, sheet.getLastRow());
  const lastCol = 24; // Column X

  const newRange = sheet.getRange(1, 1, safeLastRow, lastCol);

  // setNamedRange automatically updates an existing range or creates a new one
  ss.setNamedRange(rangeName, newRange);

  console.log(`SUCCESS: '${rangeName}' now covers A1:X${safeLastRow}`);
}


/**
 * Helper to delete triggers by name.
 */
function deleteTriggersByName(functionName) {
  if (typeof functionName !== 'string' || functionName.trim() === '') return 0;

  let deletedCount = 0;
  try {
    const allTriggers = ScriptApp.getProjectTriggers();
    allTriggers.forEach(trigger => {
      if (trigger.getHandlerFunction() === functionName &&
        trigger.getEventType() === ScriptApp.EventType.CLOCK) {
        try {
          ScriptApp.deleteTrigger(trigger);
          deletedCount++;
        } catch (e) { }
      }
    });
  } catch (e) {
    console.error(`Error deleting triggers: ${e.message}`);
  }
  return deletedCount;
}

function _smartResetMarketDataJobState(error) {


  const SCRIPT_PROP = PropertiesService.getScriptProperties();

  // Split the logging so successes are INFO and errors are ERRORs
  if (error) {
    console.error(`RESETTING Market Data Job State: FATAL ERROR - ${error.message}`);
  } else {
    console.info(`RESETTING Market Data Job State: Clean Pipeline Completion.`);
  }

  const executionKeys = ['marketDataJobStep', 'marketDataJobIsActive'];
  const progressKeys = ['marketDataRequestIndex', 'marketDataNextWriteRow', 'marketDataChunkSize', 'marketDataFinalizeStep', 'marketDataSetupStep'];

  try {
    if (error) {
      const errMsg = error.message || error.toString();
      SCRIPT_PROP.setProperty('MARKET_DATA_LAST_FATAL_ERROR', `${new Date().toLocaleTimeString()} - ${errMsg}`);

      // --- THE SMART SELECTOR ---
      // Determine action based on the specific error string

      if (errMsg.includes("Zero rows returned") || errMsg.includes("empty crates")) {
        // FUZ API FAILURE: The data source is dead.
        // Action: Hard kill. Wipe everything so we don't write corrupted data.
        console.error("-> Routing: FUZ API FAILURE. Executing Hard Kill.");
        executionKeys.forEach(k => SCRIPT_PROP.deleteProperty(k));
        progressKeys.forEach(k => SCRIPT_PROP.deleteProperty(k));

      }
      else if (errMsg.includes("Transient") || errMsg.includes("timeout") || errMsg.includes("busy")) {
        // GOOGLE INFRASTRUCTURE FAILURE: Random Sheets lockup or API timeout.
        // Action: Soft Bounce. Kill the execution lock, but save the progress index so it resumes.
        console.warn("-> Routing: TRANSIENT GOOGLE ERROR. Executing Soft Bounce (Progress Saved).");
        executionKeys.forEach(k => SCRIPT_PROP.deleteProperty(k));

      }
      else if (errMsg.includes("Quota Exhausted") || errMsg.includes("Service invoked too many times")) {
        // QUOTA DEATH: We are completely out of Google execution time.
        // Action: System Lockdown. Trigger the global kill switch.
        console.error("-> Routing: QUOTA DEATH. Engaging Global Lockdown.");
        SCRIPT_PROP.setProperty('DAILY_QUOTA_EXHAUSTED', 'true');
        executionKeys.forEach(k => SCRIPT_PROP.deleteProperty(k));
        progressKeys.forEach(k => SCRIPT_PROP.deleteProperty(k));

      }
      else {
        // UNKNOWN ERROR: Unhandled exception. Default to a safe Hard Kill.
        console.error("-> Routing: UNKNOWN FATAL ERROR. Executing Hard Kill.");
        executionKeys.forEach(k => SCRIPT_PROP.deleteProperty(k));
        progressKeys.forEach(k => SCRIPT_PROP.deleteProperty(k));
      }

    } else {
      // MANUAL / CLEAN WIPE (Called by Finalizer on success, or manual trigger)
      const allKeys = [...executionKeys, ...progressKeys, 'MARKET_DATA_LAST_FATAL_ERROR'];
      allKeys.forEach(k => SCRIPT_PROP.deleteProperty(k));
    }
  } catch (propError) {
    console.error(`Error deleting properties during reset: ${propError.message}`);
  }

  // Always clear the triggers to prevent ghost executions
  deleteTriggersByName('updateMarketDataSheet');
  deleteTriggersByName('finalizeMarketDataUpdate');
  console.log("Market data job state smart reset complete.");
}

function executeWithTryLock(funcToRun, functionName, timeoutMs) {
  const defaultTimeout = (typeof LOCK_TIMEOUT_MS !== 'undefined') ? LOCK_TIMEOUT_MS : 10000;
  const effectiveTimeout = (typeof timeoutMs === 'number') ? timeoutMs : defaultTimeout;
  const stateKey = (typeof GLOBAL_STATE_KEY !== 'undefined') ? GLOBAL_STATE_KEY : 'GLOBAL_SYSTEM_STATE';

  if (typeof funcToRun !== 'function') {
    console.error("executeWithTryLock: Provided target is not a function.");
    return false;
  }

  const targetName = functionName || 'UnknownFunction';
  const lock = LockService.getScriptLock();

  // RE-ENTRANCY CHECK: If this execution already holds the lock, run directly!
  if (lock.hasLock()) {
    console.log(`--- Re-entering Execution (Already Locked): ${targetName} ---`);
    try {
      return funcToRun();
    } catch (e) {
      console.error(`Unhandled exception in re-entrant ${targetName}: ${e.message}`);
      return false;
    }
  }

  if (lock.tryLock(effectiveTimeout)) {
    try {
      const systemState = PropertiesService.getScriptProperties().getProperty(stateKey) || 'RUNNING';
      if (systemState === 'MAINTENANCE') {
        console.warn(`Skipping ${targetName}: System is in MAINTENANCE mode.`);
        return false;
      }

      console.log(`--- Starting Execution (TryLock): ${targetName} ---`);
      return funcToRun();
    } catch (e) {
      console.error(`Unhandled exception in ${targetName}: ${e.message}`);
      return false;
    } finally {
      lock.releaseLock();
      console.log(`Script Lock released for ${targetName}.`);
    }
  } else {
    console.warn(`Skipping execution of ${targetName}: Script Lock was busy.`);
    return false;
  }
}



/**
 * Wraps a function in a ScriptLock waitLock().
 */
function executeWithWaitLock(funcToRun, functionName, timeoutMs = LOCK_WAIT_TIMEOUT_MS) {
  const lock = LockService.getScriptLock();
  try {
    lock.waitLock(timeoutMs);
  } catch (e) {
    console.error(`Could not acquire Script Lock for ${functionName}.`);
    throw e;
  }

  try {
    const systemState = PropertiesService.getScriptProperties().getProperty(GLOBAL_STATE_KEY) || 'RUNNING';
    if (systemState === 'MAINTENANCE') {
      console.warn(`Skipping ${functionName}: MAINTENANCE mode.`);
      return null;
    }

    console.log(`--- Starting Execution (WaitLock): ${functionName} ---`);
    return funcToRun();
  } catch (e) {
    console.error(`Unhandled exception in ${functionName}: ${e.message}`);
    throw e;
  } finally {
    lock.releaseLock();
    console.log(`Script Lock released for ${functionName}.`);
  }
}

function masterOrchestrator() {
  const now = new Date();
  const NOW_MS = now.getTime();

  // WIDENED BLACKOUT: Pause during EVE Downtime AND the 11:20 UTC Master Reset window (11:00 to 11:35 UTC)
  if (now.getUTCHours() === 11 && now.getUTCMinutes() < 35) {
    console.log("[Maintenance] EVE Downtime / Master Reset window active. Pausing cycle to protect quota.");
    return;
  }

  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const LOG = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('ORCHESTRATOR') : console;

  // 1. Read state variables right at the top
  const marketDataStep = SCRIPT_PROP.getProperty('marketDataJobStep');

  // --- 2. PROACTIVE QUOTA COMPLIANCE ---
  const lockStatus = typeof checkNetworkLock === 'function' ? checkNetworkLock() : { locked: false, type: null };
  if (lockStatus.locked) {
    (LoggerEx?.error || console.error)(`KICKOFF ABORTED: ${lockStatus.type} limit is active. Run masterNetworkReset() to clear.`);
    return;
  }

  // --- 4. SMART NUDGE GATE: FINALIZER ---
  if (marketDataStep === 'FINALIZING') {
    const leaseUntil = parseInt(SCRIPT_PROP.getProperty('marketDataJobLeaseUntil') || '0', 10);

    if (NOW_MS > (leaseUntil + 10000)) {
      LOG.warn("Finalizer stalled (Lease expired). Reviving finalizer.");

      SCRIPT_PROP.setProperty('marketDataJobLeaseUntil', (NOW_MS + 300000).toString());

      if (typeof scheduleOneTimeTrigger === 'function') {
        // Pass 'true' to bypass the MAINTENANCE block for finalizer revival
        scheduleOneTimeTrigger("finalizeMarketDataUpdate", 5000, true);
      }
    } else {
      LOG.info("Market Data Active (FINALIZING). Finalizer is leased and running.");
    }
    return;
  }

  // --- 5. MARKET DATA ENGINE DISPATCH ---
  const lastMarketRun = parseInt(SCRIPT_PROP.getProperty('MARKET_DATA_LAST_RUN_TS') || '0', 10);
  const timeSinceLastRun = NOW_MS - lastMarketRun;

  const RUN_INTERVAL_MS = 30 * 60 * 1000; // 30 minutes

  if (timeSinceLastRun > RUN_INTERVAL_MS) {
    const leaseUntil = parseInt(SCRIPT_PROP.getProperty('marketDataJobLeaseUntil') || '0', 10);
    const isJobActive = leaseUntil > NOW_MS;

    if (!isJobActive) {
      LOG.info(`DISPATCHING MARKET DATA JOB (30m Cycle).`);
      SCRIPT_PROP.setProperty('marketDataJobStep', STATE_FLAGS.NEW_RUN); // Explicitly reset step
      SCRIPT_PROP.setProperty('marketDataJobLeaseUntil', (NOW_MS + 300000).toString());
      if (typeof updateMarketDataSheet === 'function') updateMarketDataSheet(NOW_MS);
      return;
    }
  }

  // --- 6. SMART NUDGE GATE: WORKER ---
  if (marketDataStep === 'PROCESSING' || marketDataStep === 'NEW_RUN') {
    const leaseUntil = parseInt(SCRIPT_PROP.getProperty('marketDataJobLeaseUntil') || '0', 10);

    if (NOW_MS > (leaseUntil + 10000)) {
      LOG.info(`Market Data engine stalled (Lease expired). Nudging worker.`);
      SCRIPT_PROP.setProperty('marketDataJobLeaseUntil', (NOW_MS + 300000).toString());
      if (typeof updateMarketDataSheet === 'function') updateMarketDataSheet(NOW_MS);
    } else {
      LOG.info(`Market Data Active (${marketDataStep}). Worker loop leased and running.`);
    }
    return;
  }

  // --- 7. MAINTENANCE & IDLE TASKS ---
  LOG.info(`Market Data Idle. Attempting Maintenance cycle.`);
  if (typeof executeWithTryLock === 'function') {
    executeWithTryLock(runMaintenanceJobs, 'runMaintenanceJobs');
  }
}

function UNLOCK_MarketData_Engine() {
  const props = PropertiesService.getScriptProperties();

  // Wipe the step trackers so the Orchestrator sees it as idle
  props.deleteProperty('marketDataJobStep');
  props.deleteProperty('marketDataJobLeaseUntil');

  // Make sure the system isn't stuck in Anesthesia mode
  props.setProperty('GLOBAL_SYSTEM_STATE', 'RUNNING');

  console.log("System state restored to RUNNING. Orchestrator will dispatch on next tick.");
}

function forceResetMaint() {
  const props = PropertiesService.getScriptProperties();
  props.deleteProperty('BOM_MAINTENANCE_LEASE');
  props.deleteProperty('LAST_RUN_generateFullBOMData');
  props.setProperty('MAINTENANCE_QUEUE_INDEX', '0');
  console.log("State cleared. BOM Engine is now next in queue.");
}

// Add this helper to your script
function checkQuotaAndHalt() {
  if (PropertiesService.getScriptProperties().getProperty('DAILY_QUOTA_EXHAUSTED') === 'true') {
    console.warn("[ABORT] Quota Exhausted. Pipeline halting execution.");
    return true; // Return true if we need to halt
  }
  return false;
}

function runUnifiedTycoonPipeline(ss, startTime) {
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('TYCOON_PIPELINE') : console;
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();

  const GLOBAL_START_TIME = startTime || Date.now();
  const TIME_LIMIT = (typeof SOFT_TIME_LIMIT_MS !== 'undefined') ? SOFT_TIME_LIMIT_MS : 240000;
  const isTimeUp = () => (Date.now() - GLOBAL_START_TIME > TIME_LIMIT);

  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const PHASE_KEY = 'TYCOON_PIPELINE_PHASE';
  let phase = parseInt(SCRIPT_PROP.getProperty(PHASE_KEY) || '1', 10);
  if (isNaN(phase) || phase < 1 || phase > 6) phase = 1;

  log.info(`--- Starting Unified Tycoon Pipeline at Step ${phase}/6 ---`);

  let needsWakeUp = false;

  try {
    // STEP 1: Projected Cost Table (Sheet must be awake to read OverviewData)
    if (phase === 1 && !isTimeUp()) {
      log.info('Step 1/6: Projected Cost Table...');
      generateProjectedCostTable(ss);
      phase = 2;
      SCRIPT_PROP.setProperty(PHASE_KEY, '2');
    }

    // STEP 2: Full BOM Data Calculation (Sheet must be awake to read ProductionList)
    if (phase === 2 && !isTimeUp()) {
      log.info('Step 2/6: Full BOM Data Calculation...');
      generateFullBOMData(ss);
      phase = 3;
      SCRIPT_PROP.setProperty(PHASE_KEY, '3');
    }

    // --- ENGAGE ANESTHESIA FOR STEPS 3-5 ONLY ---
    if (phase >= 3 && phase <= 5 && !isTimeUp() && typeof pauseSheet === 'function') {
      needsWakeUp = pauseSheet(ss);
    }

    // STEP 3: Reprocessed Value Table
    if (phase === 3 && !isTimeUp()) {
      log.info('Step 3/6: Reprocessed Value Table...');
      generateReprocessedValueTable(ss);
      phase = 4;
      SCRIPT_PROP.setProperty(PHASE_KEY, '4');
    }

    // STEP 4: Pending Reprocessing Yield
    if (phase === 4 && !isTimeUp()) {
      log.info('Step 4/6: Pending Reprocessing Yield...');
      generatePendingReprocessingYield(ss);
      phase = 5;
      SCRIPT_PROP.setProperty(PHASE_KEY, '5');
    }

    // STEP 5: Calculating Consumption Velocity
    if (phase === 5 && !isTimeUp()) {
      log.info('Step 5/6: Calculating Consumption Velocity...');
      calculateConsumptionVelocity(ss);
      phase = 6;
      SCRIPT_PROP.setProperty(PHASE_KEY, '6');
    }

    // --- WAKE UP SHEET BEFORE STEP 6 WITHOUT FORCED BAIL ---
    if (needsWakeUp && typeof wakeUpSheet === 'function') {
      wakeUpSheet(ss);
      needsWakeUp = false;
      SpreadsheetApp.flush();
      log.info('Sheet woken up after Steps 3-5; continuing directly into Step 6.');
    }

    // STEP 6: Consolidated Requirements & Runway (Sheet is awake for live formulas)
    if (phase === 6 && !isTimeUp()) {
      log.info('Step 6/6: Consolidated Requirements & Runway...');
      generateConsolidatedRequirements(ss);
      phase = 7;
      SCRIPT_PROP.deleteProperty(PHASE_KEY);
    }

    if (phase <= 6) {
      const elapsedSec = ((Date.now() - GLOBAL_START_TIME) / 1000).toFixed(1);
      log.warn(`Pipeline paused before Step ${phase}/6 due to time limit (${elapsedSec}s elapsed). Will resume on next tick.`);
      return false;
    }

    const totalTimeSec = ((Date.now() - GLOBAL_START_TIME) / 1000).toFixed(1);
    log.info(`--- Pipeline Fully Complete. Total Execution Time: ${totalTimeSec}s ---`);
    return true;

  } catch (e) {
    log.error(`Step ${phase}/6 Failed: ${e.message}`, e);
    return false;
  } finally {
    if (needsWakeUp && typeof wakeUpSheet === 'function') {
      try {
        wakeUpSheet(ss);
      } catch (e) { }
    }
  }
}


function trigger_runUnifiedTycoonPipeline() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('TRIGGER') : console;

  ss.toast("Attempting to secure lock...", "Tycoon Pipeline", 3);
  const startTime = Date.now();

  const success = executeWithTryLock(() => {
    try {
      ss.toast("Lock secured. Pipeline running...", "Tycoon Pipeline", 5);
      log.info("Manual trigger: runUnifiedTycoonPipeline started.");

      const pipelineResult = runUnifiedTycoonPipeline(ss, startTime);
      if (!pipelineResult) {
        log.error("runUnifiedTycoonPipeline returned false.");
        return false;
      }

      PropertiesService.getScriptProperties().setProperty('LAST_RUN_runUnifiedTycoonPipeline', startTime.toString());

      log.info("Manual trigger: runUnifiedTycoonPipeline completed.");
      ss.toast("Execution completed successfully.", "Tycoon Pipeline", 5);
      return true;
    } catch (e) {
      log.error("Manual Tycoon Pipeline failed: " + e.message);
      ss.toast("Pipeline encountered an error. Check logs.", "Tycoon Pipeline", 8);
      return false;
    }
  }, 'trigger_runUnifiedTycoonPipeline', 240000);

  if (success === false) {
    ss.toast("System is currently busy or in Maintenance mode. Try again in a moment.", "Pipeline Blocked", 8);
  }
}

function runMaintenanceJobs(explicitNowMs) {
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const NOW_MS = explicitNowMs || new Date().getTime();
  const MAX_BUDGET_MS = 240000; // 4-minute safety ceiling (SOFT_LIMIT_MS)
  let jobsExecuted = 0;

  // --- COLLISION GUARD: Yield ONLY if Market Data Engine is actively running ---
  const marketStep = SCRIPT_PROP.getProperty('marketDataJobStep');
  if (marketStep && marketStep !== 'IDLE') {
    console.log(`[Maintenance] Market Data Engine active (${marketStep}). Yielding maintenance cycle.`);
    return;
  }

  if (SCRIPT_PROP.getProperty('AssetCache_JobStatus') === 'FINALIZING') {
    console.log("[Maintenance] Asset finalization pending. Forcing execution immediately.");
    if (typeof finalizeAssetCacheJob === 'function') finalizeAssetCacheJob();
    return;
  }

  const d = new Date(NOW_MS);
  if (d.getUTCHours() === 11 && d.getUTCMinutes() < 16) {
    console.log("[Maintenance] EVE Downtime active. Pausing cycle.");
    return;
  }

  const QUEUE_INDEX_KEY = 'MAINTENANCE_QUEUE_INDEX';
  let currentIndex = parseInt(SCRIPT_PROP.getProperty(QUEUE_INDEX_KEY) || '0', 10);
  if (currentIndex >= JOB_QUEUE.length) currentIndex = 0;

  let iterations = 0;
  while (iterations < JOB_QUEUE.length) {
    // --- BUDGET CHECK (Manual Elapsed Time) ---
    const elapsedMs = Date.now() - NOW_MS;
    const maxBudgetMs = 240000; // 4 minutes

    if (elapsedMs > maxBudgetMs) {
      console.log(`[Maintenance] Time budget reached (${Math.round(elapsedMs / 1000)}s elapsed). Yielding remaining queue.`);
      return;
    }

    const job = JOB_QUEUE[currentIndex];
    const lastRunKey = 'LAST_RUN_' + job.name;
    const lastRunTs = parseInt(SCRIPT_PROP.getProperty(lastRunKey) || '0', 10);
    const isDue = (NOW_MS - lastRunTs) >= job.interval;

    if (isDue) {
      console.log(`[Maintenance] Dispatching: ${job.name} (Jobs run this tick: ${jobsExecuted})`);

      try {
        const fn = (typeof globalThis !== 'undefined' ? globalThis[job.name] : this[job.name]);

        if (typeof fn === 'function') {
          const ss = SpreadsheetApp.getActiveSpreadsheet();
          const result = fn(ss, NOW_MS);

          if (result === false) {
            console.warn(`[Maintenance] ${job.name} reported a soft failure. Pausing multi-job run.`);
            return;
          }

          SCRIPT_PROP.setProperty(lastRunKey, NOW_MS.toString());
          jobsExecuted++;

          currentIndex = (currentIndex + 1) % JOB_QUEUE.length;
          SCRIPT_PROP.setProperty(QUEUE_INDEX_KEY, currentIndex.toString());

          console.log(`[Maintenance] ${job.name} completed successfully.`);

          // THE FIX: Break loop early if a massive pipeline finished
          if (job.heavyweight) {
            console.log(`[Maintenance] Heavyweight job '${job.name}' completed. Halting cycle early to clear memory.`);
            break;
          }

          iterations++;
          continue;
        }
      } catch (e) {
        console.error(`[Maintenance] Critical Failure in ${job.name}: ${e.message}`);
        return;
      }
    }

    currentIndex = (currentIndex + 1) % JOB_QUEUE.length;
    iterations++;
  }

  console.log(`Maintenance Cycle Complete. Executed ${jobsExecuted} job(s) this tick.`);
}

/**
 * Market Data Worker (Nitro Edition - HYBRID)
 * Phase 1: Surgical Pause (Prevent creation crash)
 * Phase 2: Live Write (Slice-from-Index, Stream Flattening)
 */
function updateMarketDataSheet(statTime) {
  const trueStart = new Date().getTime();
  const START_TIME = (typeof statTime === 'number') ? statTime : trueStart;

  if (isSdeJobRunning()) {
    console.warn("ABORT: SDE Update in progress. Parking Market Tycoon.");
    return;
  }

  const scriptLock = LockService.getScriptLock();
  if (!scriptLock.tryLock(1000)) {
    console.warn("ABORT: updateMarketDataSheet is already running. Bouncing overlapping trigger.");
    return;
  }

  try {
    const SCRIPT_PROP = PropertiesService.getScriptProperties();
    const PROP_KEY_STEP = 'marketDataJobStep';
    const PROP_KEY_WRITE_INDEX = 'marketDataNextWriteRow';
    const PROP_KEY_CHUNK_SIZE = 'marketDataChunkSize';
    const PROP_KEY_LEASE = 'marketDataJobLeaseUntil';
    const PROP_KEY_MARKET_LAST_RUN = 'MARKET_DATA_LAST_RUN_TS';

    SCRIPT_PROP.setProperty(PROP_KEY_MARKET_LAST_RUN, START_TIME.toString());

    const START_ROW = 2;
    const DATA_SHEET_HEADERS = ["cacheKey", "type_id", "location_type", "location_id", "sell_min", "buy_max", "sell_volume", "buy_volume", "last_updated"];

    var ss_anchor = SpreadsheetApp.getActiveSpreadsheet();
    let currentStep = SCRIPT_PROP.getProperty(PROP_KEY_STEP) || STATE_FLAGS.NEW_RUN;

    // --- Phase 1: NEW_RUN (SURGICAL PAUSE & PREP) ---
    if (currentStep === STATE_FLAGS.NEW_RUN) {
      console.log(`State: ${STATE_FLAGS.NEW_RUN}.`);

      let masterRequests;
      try {
        masterRequests = getMasterBatchFromControlTable(ss_anchor);
      } catch (readErr) {
        console.warn(`[Worker] Transient Google API read timeout in Phase 1: ${readErr.message}. Rescheduling 30s.`);
        scheduleOneTimeTrigger('updateMarketDataSheet', 30000);
        return;
      }

      if (!masterRequests || masterRequests.length === 0) {
        _smartResetMarketDataJobState(new Error("Control Table empty"), true);
        return;
      }

      // Direct execution to eliminate nested lock collision with outer scriptLock
      try {
        const result = prepareTempSheet(ss_anchor, tempSheetName, DATA_SHEET_HEADERS);
        if (!result.success) {
          throw new Error(result.error || "Unknown Prep Failure");
        }
        if (result.state) {
          result.state.hideSheet();
        }
      } catch (prepErr) {
        console.warn(`[Worker] Sheet prep failed: ${prepErr.message}`);
        scheduleOneTimeTrigger('updateMarketDataSheet', RETRY_DELAY_MS);
        return;
      }

      SCRIPT_PROP.setProperty(PROP_KEY_WRITE_INDEX, '0');
      SCRIPT_PROP.deleteProperty(PROP_KEY_CHUNK_SIZE);
      SCRIPT_PROP.setProperty(PROP_KEY_STEP, 'PROCESSING');

      scheduleOneTimeTrigger('updateMarketDataSheet', 1000);
      return;
    }

    // --- Phase 2: WRITE (Slice-From-Index & Stream-Flattening) ---
    if (currentStep === 'PROCESSING' || currentStep === 'WRITE') {

      let masterRequests_stable;
      try {
        masterRequests_stable = getMasterBatchFromControlTable(ss_anchor);
      } catch (readErr) {
        console.warn(`[Worker] Transient Google API read timeout in Phase 2: ${readErr.message}. Rescheduling 30s.`);
        scheduleOneTimeTrigger('updateMarketDataSheet', 30000);
        return;
      }

      if (!masterRequests_stable || masterRequests_stable.length === 0) {
        _smartResetMarketDataJobState(new Error("Control Table empty during processing"), true);
        return;
      }

      // 1. GET THE RESUME INDEX
      const RESUME_INDEX = parseInt(SCRIPT_PROP.getProperty(PROP_KEY_WRITE_INDEX) || '0');

      // 2. SLICE THE FETCH
      const pendingRequests = masterRequests_stable.slice(RESUME_INDEX);

      if (pendingRequests.length === 0) {
        console.warn("Worker woke up but no pending requests left. Finalizing.");
        SCRIPT_PROP.setProperty(PROP_KEY_STEP, STATE_FLAGS.FINALIZING);
        scheduleOneTimeTrigger('finalizeMarketDataUpdate', 1000, true);
        return;
      }

      let allRowsToWrite = [];

      try {
        console.log(`Fetching market data for remaining ${pendingRequests.length} requests (Resume Index: ${RESUME_INDEX})...`);
        const marketDataCrates = fuzAPI.getDataForRequests(pendingRequests);
        const currentTimeStamp = new Date();

        if (!marketDataCrates || marketDataCrates.length === 0) {
          throw new Error("Fuz API returned empty crates.");
        }

        for (let i = 0; i < marketDataCrates.length; i++) {
          const crate = marketDataCrates[i];
          if (crate && crate.fuzObjects) {
            for (let j = 0; j < crate.fuzObjects.length; j++) {
              const item = crate.fuzObjects[j];
              if (item && item.type_id != null) {
                allRowsToWrite.push([
                  "", item.type_id,
                  crate.market_type || '', crate.market_id || '',
                  item.sell?.min ?? '', item.buy?.max ?? '',
                  item.sell?.volume ?? 0, item.buy?.volume ?? 0,
                  currentTimeStamp
                ]);
              }
            }
          }
        }

        marketDataCrates.length = 0; // Immediate purge

        if (allRowsToWrite.length === 0) {
          console.error("Worker: allRowsToWrite is empty! Aborting write to prevent data wipe.");
          _smartResetMarketDataJobState(new Error("Zero rows returned from API - Aborted Write"));
          return;
        }
      } catch (e) {
        console.error("Worker caught fatal fetch error: " + e.message);
        _smartResetMarketDataJobState(e);
        return;
      }

      let writeState = {
        logInfo: console.log, logError: console.error, logWarn: console.warn,
        // 3. TELL WRITER TO START FROM 0 OF OUR NEW SLICED ARRAY
        nextBatchIndex: 0,
        ss: ss_anchor,
        metrics: { startTime: START_TIME },
        config: {
          ...(typeof NITRO_CONFIG !== 'undefined' ? NITRO_CONFIG : {}),
          MAX_CELLS_PER_CHUNK: 40000,
          MAX_CHUNK_SIZE: 2000,
          currentChunkSize: parseInt(SCRIPT_PROP.getProperty(PROP_KEY_CHUNK_SIZE) || '1000')
        }
      };

      // 4. OFFSET THE SHEET START ROW DYNAMICALLY
      const DYNAMIC_START_ROW = START_ROW + RESUME_INDEX;

      const writeResult = writeDataToSheet(tempSheetName, allRowsToWrite, DYNAMIC_START_ROW, 1, writeState);

      // Explicit memory purge
      allRowsToWrite = null;

      if (writeResult.success) {
        console.log("Write SUCCESS. Transitioning to FINALIZING.");
        SCRIPT_PROP.setProperty(PROP_KEY_STEP, STATE_FLAGS.FINALIZING);

        const NOW_MS = new Date().getTime();
        SCRIPT_PROP.setProperty(PROP_KEY_LEASE, (NOW_MS + 300000).toString());

        SCRIPT_PROP.deleteProperty(PROP_KEY_CHUNK_SIZE);
        SCRIPT_PROP.deleteProperty(PROP_KEY_WRITE_INDEX);
        scheduleOneTimeTrigger('finalizeMarketDataUpdate', RESCHEDULE_DELAY_MS, true);
      }
      else {
        const relativeNextIndex = writeResult.state?.nextBatchIndex;

        if (relativeNextIndex != null) {
          // 5. ADD THE OFFSET BACK WHEN SAVING PROGRESS
          const absoluteNextIndex = RESUME_INDEX + relativeNextIndex;
          console.warn(`Write paused. Next absolute resume index: ${absoluteNextIndex}. Saving state...`);

          SCRIPT_PROP.setProperty(PROP_KEY_WRITE_INDEX, absoluteNextIndex.toString());

          if (writeResult.state?.config?.currentChunkSize) {
            SCRIPT_PROP.setProperty(PROP_KEY_CHUNK_SIZE, writeResult.state.config.currentChunkSize.toString());
          }

          Utilities.sleep(1000);
          scheduleOneTimeTrigger('updateMarketDataSheet', 30000);
        } else {
          _smartResetMarketDataJobState(new Error(`Write Failure: ${writeResult.error || 'Unknown'}`));
        }
      }
    }
  } finally {
    scriptLock.releaseLock();
  }
}


function finalizeMarketDataUpdate(ss) {
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const SCRIPT_PROP = PropertiesService.getScriptProperties();

  if (SCRIPT_PROP.getProperty('marketDataJobStep') !== 'FINALIZING') {
    console.warn("Aborting: Not in FINALIZING state. (Likely a stray trigger).");
    return;
  }

  let needsWakeUp = false;
  try {
    const txn = guardedSheetTransaction(() => {
      needsWakeUp = pauseSheet(ss); // Anesthesia engaged
      return atomicSwapAndFlush(ss, 'Market_Data_Raw', 'Market_Data_Temp', { 'NR_MARKET_DATA': 'A1:I' }, true, false);
    }, 30000);

    if (txn?.success && txn?.state?.success) {
      SCRIPT_PROP.setProperty('MARKET_DATA_LAST_RUN_TS', Date.now().toString());

      // FIX 1: Corrected multiplication syntax for 30-minute cooldown
      const cooldownLease = Date.now() + (30 * 60 * 1000);
      SCRIPT_PROP.setProperty('marketDataJobLeaseUntil', cooldownLease.toString());

      // FIX 2: Immediately wipe step and clear triggers so orchestrator never sees a "stalled" job
      SCRIPT_PROP.deleteProperty('marketDataJobStep');
      deleteTriggersByName('finalizeMarketDataUpdate');

      _smartResetMarketDataJobState(null);
      scheduleOneTimeTrigger('runDeferredMarketSyncs', 60000, true);
    } else {
      const err = txn?.error || txn?.errorMessage || txn?.state?.errorMessage || 'Unknown Error';
      if (err.includes("Lock Conflict") || err.includes("busy")) {
        scheduleOneTimeTrigger('finalizeMarketDataUpdate', 15000, true);
      } else {
        _smartResetMarketDataJobState(new Error("Swap failed: " + err), true);
      }
    }
  } catch (e) {
    console.error("Fatal error in finalizeMarketDataUpdate: " + e.message);
    _smartResetMarketDataJobState(e);
  } finally {
    // GUARANTEE system state is always restored to RUNNING and Anesthesia is lifted
    SCRIPT_PROP.setProperty('GLOBAL_SYSTEM_STATE', 'RUNNING');

    if (needsWakeUp) {
      try { wakeUpSheet(ss); } catch (e) { }
    }
  }
}

function runDeferredMarketSyncs(ss) {
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const log = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('DEFERRED_SYNC') : console;

  const success = executeWithTryLock(() => {
    try {
      log.info("Running deferred external market syncs...");
      fetchFilteredPricesSync(ss);
      updateMarketOrdersNamedRange(ss);

      try {
        const regionStatus = syncESIRegionData(ss);
        if (regionStatus === false) {
          throw new Error("Region data sync aborted internally.");
        }
      } catch (e) {
        log.error("ESI_Region Sync Error (Data preserved): " + e.message);
        throw e; // Bubble it up so caller knows it failed
      }

      log.info("Deferred market syncs completed successfully.");
      return true;
    } catch (e) {
      log.error("Deferred market sync error: " + e.message);
      return false;
    }
  }, 'runDeferredMarketSyncs', 30000);

  // Handle both lock contention AND internal function failure (success === false)
  if (success === false) {
    log.warn("Deferred syncs failed or lock was busy. Rescheduling retry in 15s...");
    scheduleOneTimeTrigger('runDeferredMarketSyncs', 15000, true);
  }
}

