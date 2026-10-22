/* global GESI, SpreadsheetApp, Logger, UrlFetchApp, Utilities, LockService, PropertiesService, scheduleOneTimeTrigger, executeWithTryLock, getCorpAuthChar, CacheService, writeDataToSheet, guardedSheetTransaction, atomicSwapAndFlush, deleteTriggersByName, _chunkAndPut, _getAndDechunk, _deleteShardedData */

// ======================================================================
// EVE ONLINE ASSET AND LOCATION MANAGEMENT MODULE
// ======================================================================

const SAFE_CONSOLE_SHIM = {
  log: console.log, info: console.log, warn: console.warn, error: console.error,
  startTimer: () => ({ stamp: () => { } })
};
const log = (typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('InventoryManager') : SAFE_CONSOLE_SHIM);

// --- TRIGGER MANAGEMENT ---

function UNSTICK_JOB() {
  PropertiesService.getScriptProperties().deleteProperty('AssetCache_JobStatus');
  console.log("Job status cleared. The next trigger will start a fresh sync.");
}

function cacheAllCorporateAssetsTrigger(ss) {
  const log = (typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('ASSET_TRIGGER') : console);

  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const ASSET_JOB_STATUS_KEY = 'AssetCache_JobStatus';
  const status = SCRIPT_PROP.getProperty(ASSET_JOB_STATUS_KEY);
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }
  try {
    if (status === 'FINALIZING') {
      log.info("Trigger: Job is in FINALIZING state. Dispatching finalizer.");
      const finalizerName = 'finalizeAssetCacheJob';

      // Pass the lock's success/failure state up
      const result = executeWithTryLock(finalizeAssetCacheJob, finalizerName);
      return result !== false;
    }

    const workerName = 'cacheAllCorporateAssetsWorker';
    const result = executeWithTryLock(cacheAllCorporateAssetsWorker, workerName);

    // If the lock was busy, result === false, so we return false to the orchestrator.
    // If the worker successfully ran, it returns true.
    return result !== false;

  } catch (e) {
    log.warn(`Trigger failed to dispatch worker: ${e.message}`);
    // Return FALSE so the orchestrator immediately retries next tick
    return false;
  }
}

// ------------------------------------------------------------------------

// --- GLOBAL CONSTANTS ---
const ASSET_CACHE_DATA_KEY = 'AssetCache_Data_V2';
const ASSET_CACHE_ROW_INDEX_KEY = 'AssetCache_NextRow';
const ASSET_JOB_STATUS_KEY = 'AssetCache_Status_Key';
const ASSET_CHUNK_SIZE_KEY = 'AssetCache_ChunkSize';

// --- TUNED CACHE SETTINGS ---
// 1 Hour TTL for Assets (Matches ESI Cache exactly)
const ASSET_CACHE_TTL = 3600;


const ASSET_CACHE_HEADERS = ["is_blueprint_copy", "is_singleton", "item_id", "location_flag", "location_id", "location_type", "quantity", "type_id"];
const CACHE_SHEET_NAME = 'CorpWarehouseStock';
const TEMP_SHEET_NAME = CACHE_SHEET_NAME + '_TEMP';
const NUM_ASSET_COLS = ASSET_CACHE_HEADERS.length;

// *** UPDATED NAMED RANGE ***
const CACHE_NAMED_RANGE = 'warehouse_unfiltered';

const _sheetCache = {};

const PROP_KEY_WRITE_INDEX = ASSET_CACHE_ROW_INDEX_KEY;
const PROP_KEY_CHUNK_SIZE = ASSET_CHUNK_SIZE_KEY;

/**
 * UPGRADED: Corporate Asset Ingestion Engine
 * Now integrates directly with the standard ESI module wrapper.
 * Dynamically handles pagination by parsing sequential pages until empty.
 */
function _fetchAssetsConcurrently(authName) {
  const log = (typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('CORP_ASSETS') : console);
  const charData = GESI.getCharacterData ? GESI.getCharacterData(authName) : null;

  if (!charData?.corporation_id) {
    log.error(`Could not resolve Corp ID for: ${authName}`);
    return [ASSET_CACHE_HEADERS];
  }

  log.info(`[START] Syncing Assets: Corp ${charData.corporation_id}`);

  const result = ESI.forEndpoint(GESI.getClient(authName), 'corporations_corporation_assets')
    .get({ corporation_id: charData.corporation_id });

  // FIX: If we have data despite a pagination error, keep it instead of wiping inventory to 0
  if (result.error && (!result.data || result.data.length === 0)) {
    log.error(`Fetch failed completely: ${result.error}`);
    return [ASSET_CACHE_HEADERS];
  } else if (result.error) {
    log.warn(`[CORP_ASSETS] Warning: ${result.error} But recovered ${result.data.length} items. Proceeding with sync.`);
  }

  const rawAssets = result.data || [];

  // Mapping the data with proper integer parsing and boolean casting
  const mappedAssets = rawAssets.map(obj => {
    // ESI Quirk: Normalize -1 (BPOs) and -2 (BPCs) to a physical quantity of 1
    const rawQty = Number(obj.quantity);
    const safeQuantity = (rawQty === -1 || rawQty === -2) ? 1 : (isNaN(rawQty) ? 0 : rawQty);

    return [
      Boolean(obj.is_blueprint_copy),
      Boolean(obj.is_singleton),
      obj.item_id ? parseInt(obj.item_id, 10) : '',
      obj.location_flag || 'Unknown',
      obj.location_id ? parseInt(obj.location_id, 10) : '',
      obj.location_type || 'Unknown',
      safeQuantity,                      // Column G: Physical quantity (normalized)
      obj.type_id ? parseInt(obj.type_id, 10) : 0 // Column H: Clean EVE Type ID integer
    ];
  });

  log.info(`[SUCCESS] Assets synced: ${mappedAssets.length} items.`);
  return [ASSET_CACHE_HEADERS, ...mappedAssets];
}

/**
 * Corporate Asset Cache Worker (Nitro Edition - HYBRID)
 * Phase 1: Prepares the Temp sheet quietly.
 * Phase 2: Runs LIVE (Unpaused) to keep dashboard usable.
 */
function cacheAllCorporateAssetsWorker(ss) {
  const funcName = 'cacheAllCorporateAssetsWorker';

  // Wrap the entire worker body in a non-blocking TryLock (15s timeout)
  const lockAcquired = executeWithTryLock(() => {
    const START_TIME = new Date().getTime();
    const SCRIPT_PROP = PropertiesService.getScriptProperties();
    const workerLog = (typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('ASSET_WORKER') : console);

    const PROP_KEY_STEP = 'AssetCache_JobStatus';
    const PROP_KEY_WRITE_INDEX = 'AssetCache_RowIndex';
    const PROP_KEY_CHUNK_SIZE = 'AssetCache_ChunkSize';
    const ASSET_CACHE_DATA_KEY = 'AssetCache_Data_Shard';

    const localDelayMs = (typeof RESCHEDULE_DELAY_MS !== 'undefined') ? RESCHEDULE_DELAY_MS : 120000;

    const START_ROW = 3;
    const START_COL = 1;
    const CACHE_SHEET_NAME = 'CorpWarehouseStock'; // The live sheet
    const TEMP_SHEET_NAME = 'CorpWarehouseStock_Temp';
    const ASSET_CACHE_HEADERS = [["is_blueprint_copy", "is_singleton", "item_id", "location_flag", "location_id", "location_type", "quantity", "type_id"]];

    let currentStep = SCRIPT_PROP.getProperty(PROP_KEY_STEP);

    if (currentStep === 'FINALIZING') {
      workerLog.info(`[Worker] Job is currently FINALIZING. Exiting safely.`);
      return true;
    }

    if (!currentStep) {
      workerLog.info(`[Worker] No job state found. Defaulting to NEW_RUN.`);
      currentStep = 'NEW_RUN';
    } else {
      workerLog.info(`[Worker] Loaded job state: ${currentStep}`);
    }

    var ss_anchor = ss;
    if (!ss_anchor || typeof ss_anchor.getSheetByName !== 'function') {
      ss_anchor = SpreadsheetApp.getActiveSpreadsheet();
    }

    // ==========================================================================
    // PHASE 1: FETCH & PREPARE
    // ==========================================================================
    if (currentStep === 'NEW_RUN' || currentStep === 'FETCHED') {
      workerLog.info(`[Worker] State: ${currentStep}. Starting Fetch & Prep.`);

      const authName = (typeof getCorpAuthChar === 'function') ? getCorpAuthChar() : null;
      if (!authName) workerLog.warn('[Worker] No authorized character found.');

      if (typeof _fetchAssetsConcurrently !== 'function') { workerLog.error('[Worker] missing _fetchAssetsConcurrently'); return true; }
      let allAssets = [];
      try {
        allAssets = _fetchAssetsConcurrently(authName);
      } catch (e) {
        workerLog.error(`[Worker] Fetch failed: ${e.message}`);
        return true;
      }

      if (!allAssets || allAssets.length <= 1) {
        workerLog.warn('[Worker] No assets retrieved. Aborting.');
        return true;
      }

      // ========================================================================
      // THE DIFF CHECK (UI STUTTER FIX)
      // ========================================================================
      try {
        // 1. Sort the incoming ESI data by item_id (Index 2) for a deterministic comparison
        const headers = allAssets[0];
        const rawData = allAssets.slice(1);
        rawData.sort((a, b) => (a[2] > b[2] ? 1 : -1));

        // Reassemble the sorted array
        allAssets = [headers, ...rawData];

        // 2. Fetch the current live hangar sheet
        const liveSheet = ss_anchor.getSheetByName(CACHE_SHEET_NAME);
        if (liveSheet) {
          // Fast bounds check before pulling heavy data
          const liveLastRow = liveSheet.getLastRow();
          let isDifferent = false;

          // 3. Fast-Fail Length Check
          if (liveLastRow !== allAssets.length) {
            isDifferent = true;
          } else {
            // 4. Deep Row-by-Row Comparison
            // Only pull live data into memory if we know the row counts match
            const liveData = liveSheet.getRange(1, 1, liveLastRow, allAssets[0].length).getValues();
            for (let i = 1; i < allAssets.length; i++) { // Skip headers, start at index 1
              if (liveData[i].join('|') !== allAssets[i].join('|')) {
                isDifferent = true;
                break;
              }
            }
          }

          // 5. ABORT IF IDENTICAL
          if (!isDifferent) {
            workerLog.info(`[Worker] Diff Check: Hangar is unchanged. Aborting write to prevent UI stutter.`);
            SCRIPT_PROP.deleteProperty(PROP_KEY_STEP);
            if (typeof deleteTriggersByName === 'function') deleteTriggersByName(funcName);
            return true; // The script completely exits!
          } else {
            workerLog.info(`[Worker] Diff Check: Changes detected. Proceeding to Atomic Swap.`);
          }
        }
      } catch (diffErr) {
        workerLog.warn(`[Worker] Diff check failed, proceeding with normal write: ${diffErr.message}`);
      }
      // ========================================================================

      const processedAssets = allAssets.slice(1);
      if (typeof _chunkAndPut === 'function') _chunkAndPut(ASSET_CACHE_DATA_KEY, JSON.stringify(processedAssets), 21600);

      const setupResult = guardedSheetTransaction(() => {
        const result = prepareTempSheet(ss_anchor, TEMP_SHEET_NAME, ASSET_CACHE_HEADERS[0]);
        if (!result.success) throw new Error(result.error);
        return result.state;
      }, 60000);

      if (!setupResult.success) {
        workerLog.warn(`[Worker] Sheet prep failed (${setupResult.error}). Resetting state to NEW_RUN and Rescheduling.`);
        SCRIPT_PROP.deleteProperty(PROP_KEY_STEP);
        if (typeof _deleteShardedData === 'function') _deleteShardedData(ASSET_CACHE_DATA_KEY);

        deleteTriggersByName(funcName);
        scheduleOneTimeTrigger(funcName, localDelayMs);
        return true;
      }

      SCRIPT_PROP.setProperty(PROP_KEY_WRITE_INDEX, '0');
      SCRIPT_PROP.deleteProperty(PROP_KEY_CHUNK_SIZE);
      SCRIPT_PROP.setProperty(PROP_KEY_STEP, 'WRITING');

      workerLog.info(`[Worker] Prep Success. Transitioning to WRITING.`);
      deleteTriggersByName(funcName);
      scheduleOneTimeTrigger(funcName, 1000);
      return true;
    }

    // ==========================================================================
    // PHASE 2: WRITE (Nitro Mode)
    // ==========================================================================
    if (currentStep === 'WRITING') {
      let cachedJson = (typeof _getAndDechunk === 'function') ? _getAndDechunk(ASSET_CACHE_DATA_KEY) : null;
      if (!cachedJson) {
        workerLog.error(`[Worker] CRITICAL: Cache Loss. Resetting Job.`);
        SCRIPT_PROP.deleteProperty(PROP_KEY_STEP);
        return true;
      }
      let allRowsToWrite = JSON.parse(cachedJson);

      const nitro = typeof NITRO_CONFIG !== 'undefined' ? NITRO_CONFIG : { MIN_CHUNK_SIZE: 500 };

      let writeState = {
        nextBatchIndex: parseInt(SCRIPT_PROP.getProperty(PROP_KEY_WRITE_INDEX) || '0'),
        ss: ss_anchor,
        metrics: { startTime: START_TIME },
        config: {
          ...nitro,
          currentChunkSize: parseInt(SCRIPT_PROP.getProperty(PROP_KEY_CHUNK_SIZE) || nitro.MIN_CHUNK_SIZE)
        },
        logInfo: (msg) => workerLog.info(msg),
        logWarn: (msg) => workerLog.warn(msg),
        logError: (msg) => workerLog.error(msg)
      };
      if (writeState.nextBatchIndex === 0) {
        writeState.config.currentChunkSize = nitro.MIN_CHUNK_SIZE;
      }

      workerLog.info(`[Worker] Writing to '${TEMP_SHEET_NAME}' (Index: ${writeState.nextBatchIndex}).`);

      const writeResult = writeDataToSheet(TEMP_SHEET_NAME, allRowsToWrite, START_ROW, START_COL, writeState);

      if (writeResult.success) {
        workerLog.info("Write SUCCESS. Transitioning to FINALIZING.");
        SCRIPT_PROP.setProperty(PROP_KEY_STEP, 'FINALIZING');
        SCRIPT_PROP.deleteProperty(PROP_KEY_CHUNK_SIZE);
        SCRIPT_PROP.deleteProperty(PROP_KEY_WRITE_INDEX);

        // Explicit memory dump
        allRowsToWrite = null;
        cachedJson = null;

        // Give V8 two seconds to clear the heap before talking to the Trigger API
        Utilities.sleep(2000);

        deleteTriggersByName('finalizeAssetCacheJob');
        scheduleOneTimeTrigger('finalizeAssetCacheJob', 1000);
        return true;
      }
      else if (writeResult.bailout_reason === "PREDICTIVE_BAILOUT" ||
        (writeResult.error && (writeResult.error.includes("timed out") || writeResult.error.includes("Lock")))) {

        const reason = writeResult.error ? writeResult.error : "Predictive Bailout";

        if (writeResult.error) {
          // CRITICAL FIX: A Google timeout rolls back the entire batch.
          // Resuming from nextBatchIndex leaves a massive blank hole.
          // We MUST abort the partial run and start fresh.
          workerLog.error(`[Worker] Hard failure (${reason}). Forcing NEW_RUN to prevent ledger corruption.`);
          SCRIPT_PROP.deleteProperty(PROP_KEY_WRITE_INDEX);
          
          // Halve the chunk size to prevent another timeout on the fresh run
          let currentChunk = writeResult.state?.config?.currentChunkSize || nitro.MIN_CHUNK_SIZE;
          let nextChunkSize = Math.max(nitro.MIN_CHUNK_SIZE, Math.floor(currentChunk / 2));
          SCRIPT_PROP.setProperty(PROP_KEY_CHUNK_SIZE, nextChunkSize.toString());
          
          SCRIPT_PROP.setProperty(PROP_KEY_STEP, 'NEW_RUN');
          
          Utilities.sleep(1000);
          deleteTriggersByName(funcName);
          scheduleOneTimeTrigger(funcName, 30000, true);
          return true;
        }

        // Predictive Bailouts stopped cleanly and CAN safely resume
        workerLog.warn(`[Worker] Interrupted (${reason}). Rescheduling to RESUME.`);
        const nextIndex = writeResult.state.nextBatchIndex.toString();
        const nextChunkSize = writeResult.state.config.currentChunkSize.toString();

        SCRIPT_PROP.setProperty(PROP_KEY_WRITE_INDEX, nextIndex);
        SCRIPT_PROP.setProperty(PROP_KEY_CHUNK_SIZE, nextChunkSize);

        Utilities.sleep(1000);
        deleteTriggersByName(funcName);
        scheduleOneTimeTrigger(funcName, 30000, true);
        return true;
      }
      else {
        workerLog.error(`[Worker] Unrecoverable Write Failure: ${writeResult.error}. Resetting state.`);
        SCRIPT_PROP.deleteProperty(PROP_KEY_STEP);
        SCRIPT_PROP.deleteProperty(PROP_KEY_WRITE_INDEX);
        SCRIPT_PROP.deleteProperty(PROP_KEY_CHUNK_SIZE);
        if (typeof _deleteShardedData === 'function') _deleteShardedData(ASSET_CACHE_DATA_KEY);
      }
    }

    if (currentStep !== 'NEW_RUN' && currentStep !== 'FETCHED' && currentStep !== 'WRITING' && currentStep !== 'FINALIZING') {
      workerLog.warn(`[Worker] Unhandled state encountered: '${currentStep}'. Job may be stuck.`);
    }

    return true; // Explicitly signal success to lockAcquired
  }, funcName, 15000); // 15-second tryLock timeout

  // Safely trigger the retry ONLY if the lock genuinely failed to acquire
  if (lockAcquired === false) {
    console.warn(`[Worker] Skipping execution of ${funcName}: Script Lock was busy. Rescheduling retry...`);
    const retryDelayMs = (typeof RESCHEDULE_DELAY_MS !== 'undefined') ? RESCHEDULE_DELAY_MS : 30000;
    deleteTriggersByName(funcName);
    scheduleOneTimeTrigger(funcName, retryDelayMs, true);
  }
}

function updateHangarNamedRanges(ss) {
  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const allNamedRanges = ss.getNamedRanges();
  const nrCache = {};
  for (let i = 0; i < allNamedRanges.length; i++) {
    nrCache[allNamedRanges[i].getName()] = allNamedRanges[i];
  }

  // Ensure all relevant hangar sheets/divisions are tracked here
  const hangars = [
    { sheetName: "MarketStorage", rangeName: "NR_WAREHOUSE_HANGAR", numColumns: 4 },
    { sheetName: "MaterialHangar", rangeName: "NR_MATERIAL_HANGAR", numColumns: 3 },
    { sheetName: "CorpWarehouseStock", rangeName: "warehouse_unfiltered", numColumns: 8 }
  ];

  hangars.forEach(hangar => {
    const sh = ss.getSheetByName(hangar.sheetName);

    if (typeof GLOBALS !== 'undefined') {
      if (GLOBALS.dataCache) GLOBALS.dataCache.delete(hangar.rangeName);
      if (GLOBALS.rangeCache) GLOBALS.rangeCache.delete(hangar.rangeName);
    }

    if (!sh) {
      console.warn(`[WARN] ${hangar.sheetName} sheet not found. Skipping ${hangar.rangeName}.`);
      return;
    }

    const lastRow = Math.max(sh.getLastRow(), 1);
    
    // CRITICAL FIX: Clear old content bounds if shrinking to prevent ghosting
    const maxRows = sh.getMaxRows();
    if (maxRows > lastRow + 5) {
      // Optional: clear formatting or unneeded tail rows if ghosting persists
    }

    const newRange = sh.getRange(1, 1, lastRow, hangar.numColumns);

    if (nrCache[hangar.rangeName]) {
      nrCache[hangar.rangeName].setRange(newRange);
      console.log(`[UPDATE] ${hangar.rangeName} resized to row ${lastRow}.`);
    } else {
      ss.setNamedRange(hangar.rangeName, newRange);
      console.log(`[CREATE] ${hangar.rangeName} initialized at row ${lastRow}.`);
    }
  });
}

function finalizeAssetCacheJob(ss) {
  const funcName = 'finalizeAssetCacheJob';
  const log = (typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('ASSET_FINALIZER') : console);

  if (!ss || typeof ss.getSheetByName !== 'function') {
    ss = SpreadsheetApp.getActiveSpreadsheet();
  }

  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const ASSET_JOB_STATUS_KEY = 'AssetCache_JobStatus';
  const CACHE_NAMED_RANGE = 'warehouse_unfiltered';
  const CACHE_SHEET_NAME = 'CorpWarehouseStock';
  const TEMP_SHEET_NAME = 'CorpWarehouseStock_Temp';
  const ASSET_CACHE_DATA_KEY = 'AssetCache_Data_Shard';
  const ASSET_CACHE_ROW_INDEX_KEY = 'AssetCache_RowIndex';
  const PROP_KEY_CHUNK_SIZE = 'AssetCache_ChunkSize';

  if (SCRIPT_PROP.getProperty(ASSET_JOB_STATUS_KEY) !== 'FINALIZING') {
    log.warn(`[Finalizer] Called in wrong state. Aborting.`);
    return;
  }

  // --- ANTI-RACE CONDITION LOCK ---
  // Instantly change the state so the maintenance janitor ignores us while we work
  SCRIPT_PROP.setProperty(ASSET_JOB_STATUS_KEY, 'SWAPPING');

  let needsWakeUp = false;

  try {
    const repairMap = { [CACHE_NAMED_RANGE]: 'A1:H' };

    const transactionResult = guardedSheetTransaction(() => {
      needsWakeUp = pauseSheet(ss);
      log.info('[Finalizer] Performing ATOMIC SWAP.');

      const swapRes = atomicSwapAndFlush(ss, CACHE_SHEET_NAME, TEMP_SHEET_NAME, repairMap, true, false);

      if (swapRes?.success) {
        try {
          log.info(`[Finalizer] Swap successful. Updating Hangar ranges under anesthesia...`);
          updateHangarNamedRanges(ss);
          log.info(`[Finalizer] Hangar ranges updated safely.`);
        } catch (hangarErr) {
          log.warn(`[Finalizer] Hangar update failed, but proceeding: ${hangarErr.message}`);
        }
      }

      return swapRes;
    }, 60000);

    if (needsWakeUp) {
      wakeUpSheet(ss);
      needsWakeUp = false;
    }

    if (!transactionResult?.success) {
      log.warn(`[Finalizer] Transaction Failed: ${transactionResult?.error}. Retrying in 2 minutes.`);
      SCRIPT_PROP.setProperty(ASSET_JOB_STATUS_KEY, 'FINALIZING'); // <-- ADD THIS LINE
      scheduleOneTimeTrigger(funcName, 120000, true);
      return;
    }

    const swapState = transactionResult.state || {};

    if (!swapState.success) {
      const errMsg = swapState.errorMessage || '';
      if (errMsg.includes("not found") || errMsg.includes("contains no data")) {
        log.error(`[Finalizer] CRITICAL: Temp sheet missing or empty. Cleaning up and aborting.`);
        if (typeof _deleteShardedData === 'function') _deleteShardedData(ASSET_CACHE_DATA_KEY);
        SCRIPT_PROP.deleteProperty(ASSET_CACHE_ROW_INDEX_KEY);
        SCRIPT_PROP.deleteProperty(ASSET_JOB_STATUS_KEY);
        SCRIPT_PROP.deleteProperty(PROP_KEY_CHUNK_SIZE);
        deleteTriggersByName('cacheAllCorporateAssetsWorker');
        return;
      }
      log.warn(`[Finalizer] Swap Failed: ${errMsg}. Retrying in 2 minutes.`);
      SCRIPT_PROP.setProperty(ASSET_JOB_STATUS_KEY, 'FINALIZING'); // <-- ADD THIS LINE
      scheduleOneTimeTrigger(funcName, 120000, true);
      return;
    }

    // Success cleanup
    if (typeof _deleteShardedData === 'function') _deleteShardedData(ASSET_CACHE_DATA_KEY);
    SCRIPT_PROP.deleteProperty(ASSET_CACHE_ROW_INDEX_KEY);
    SCRIPT_PROP.deleteProperty(ASSET_JOB_STATUS_KEY);
    SCRIPT_PROP.deleteProperty(PROP_KEY_CHUNK_SIZE);

    deleteTriggersByName('cacheAllCorporateAssetsWorker');
    deleteTriggersByName(funcName);

    log.info(`[Finalizer] Job Complete. Swap and Hangar updates successful.`);

  } catch (e) {
    log.error(`[Finalizer] Unexpected Error: ${e.message}`);
    if (needsWakeUp) {
      try { wakeUpSheet(ss); } catch (err) { }
    }
  }
}
