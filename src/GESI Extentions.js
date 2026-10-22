// ContractItems_Fetchers.gs.js
// Robust, GAS-safe contract sync for EVE (GESI):
//    * Two-phase listing: CHARACTER -> CORPORATION (no mixing of scopes)
//    * Items fetched with HEADERS (boolean; default true in GESI)
//    * Single canonical endpoints: positional arguments
//    * Per-doc cache for auth names; per-user cache for items (scope-partitioned)
//    * LoggerEx integration (marketTracker style)
//    * All major functions now accept an optional 'ss' (Spreadsheet) argument.
//    * Uses executeLocked pattern for top-level locking and retry.
//
/* global GESI, CacheService, SpreadsheetApp, LockService, Utilities, Session, LoggerEx, ML, getOrCreateSheet, PT, _charIdMap, _getData_, _toNumberISK_, executeLocked, scheduleOneTimeTrigger, deleteTriggersByName, _measureSpreadsheetLatency */

// ==========================================================================================
// CONFIG & CONSTANTS
// ==========================================================================================

// Optional override for corp auth character. May be:
//  - a Named Range (e.g., "CORP_AUTH_CHAR"),
//  - a Sheet!A1 range (e.g., "Utility!B3"),
//  - or a literal character name (e.g., "CJ Kilman").
// If omitted/blank/invalid, we default to GESI.name, then to first authed name.
var CORP_AUTH_CHARACTER = "setting_director";

// NEW PERSISTENT PROPERTY KEY
const _CORP_AUTH_CHAR_PROP = 'GESI_PERSISTED_CORP_AUTH_CHAR';

// Rolling lookback (days) for finished item_exchange contracts.
var CONTRACT_LOOKBACK_DAYS = 30;

// Maximum number of RAW sheet rows (excluding header) to read and process for CPU safety.
const MAX_RAW_ROWS_TO_PROCESS = 50000;

// --- CRITICAL CONSTANTS (Must be defined in the module file) ---
const CONTRACTS_RAW_SHEET = "Contracts (RAW)";
const CONTRACT_ITEMS_RAW_SHEET = "Contract Items (RAW)";
const CONTRACT_RAW_COLUMNS = 16; // Number of columns in Contracts (RAW)
const ITEMS_RAW_COLUMNS = 6;     // Number of columns in Contract Items (RAW)

// Recommended Update:
const CONTRACT_STATUSES = [
  "outstanding",
  "in_progress",
  "finished",
  "finished_issuer",
  "finished_contractor",
];

const PROP_KEY_COGS_STEP = 'cogsJobStep';
const STATE_FLAGS_COGS = { FINALIZING: 'FINALIZING' };
const PROP_KEY_LAST_CONTRACT_ID = 'lastProcessedContractId';

const PROP_KEY_CONTRACT_LEASE = 'contractJobLeaseUntil';
const CONTRACT_LEASE_DURATION_MS = 60 * 60 * 1000; // 1 hour lease in milliseconds

// LEDGER SHEET CONSTANTS
const LEDGER_BUY_SHEET = 'Material_Ledger';
const LEDGER_SALE_SHEET = 'Sales_Ledger';
const LEDGER_CORP_SALE_SOURCE = 'CORP_SALE'; // New source label for corp sales
const CORP_JOURNAL_RESUME_PROP = 'CORP_JOURNAL_DIV_RESUME'; // Property for resume logic
const LEDGER_KEYS = ['source', 'type_id', 'contract_id'];

// NEW: Property to store the transaction ID of the most recently fetched (newest) record.
const CORP_JOURNAL_LAST_ID = 'CORP_JOURNAL_LAST_TRANSACTION_ID';

// --- Raw_loot (rolling 30d total) -> Material_Ledger (post deltas) ------------
const RAW_LOOT_SHEET = 'Raw_loot';
const SNAP_KEY = 'raw_loot:snapshot:v2'; // doc properties key

// NEW EXTERNAL LOOT SOURCE CONFIG (Replaces IMPORTRANGE formula)
const EXTERNAL_LOOT_SHEET_ID = "1qESXdN_BabqiJmwHS7fHkmQxntEkU7_Zfh6mhUwLfIg";
const EXTERNAL_LOOT_RANGE = "Raw_loot!A:D";


// ENDPOINTS (canonical; let GESI handle versioning)
var EP_LIST_CHAR = "characters_character_contracts";
var EP_LIST_CORP = "corporations_corporation_contracts";

var EP_ITEMS_CHAR = "characters_character_contracts_contract_items";
var EP_ITEMS_CORP = "corporations_corporation_contracts_contract_items";


// Contract list (headerless) column order fallback, if needed
var GESI_CONTRACT_COLS = [
  "acceptor_id", "assignee_id", "availability", "buyout", "collateral", "contract_id",
  "date_accepted", "date_completed", "date_expired", "date_issued", "days_to_complete",
  "end_location_id", "for_corporation", "issuer_corporation_id", "issuer_id", "price",
  "reward", "start_location_id", "status", "title", "type", "volume", "character_name"
];

// Cache TTLs (seconds)
var GESI_TTL = (GESI_TTL != null && typeof GESI_TTL === 'object') ? GESI_TTL : {};
GESI_TTL.chars = (GESI_TTL.chars != null) ? GESI_TTL.chars : 21600; // 6h (document cache)

// UPDATED: Set Contracts and Items to 60 minutes (3600 seconds)
GESI_TTL.contracts = (GESI_TTL.contracts != null) ? GESI_TTL.contracts : 3600;    // 60m
GESI_TTL.items = (GESI_TTL.items != null) ? GESI_TTL.items : 3600;    // 60m

// ADDED: Module-level cache variable to store the authenticated character name
// only once per script execution.
var _cachedAuthChar = null;
// ADDED: Cache for Named Ranges to avoid slow API lookups
var _cachedNamedRanges = {};
// NEW: Cache for authenticated GESI names (expensive call)
var _cachedAuthNames = null;
// NEW: Cache for character ID map
var _cachedCharIdMap = null;


function FORCE_WAKEUP_FORMULAS() {
  // Pass the spreadsheet directly to completely bypass any custom function traps
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const authName = getCorpAuthChar(ss);

  // Double-check the save
  if (authName) {
    PropertiesService.getScriptProperties().setProperty('GESI_PERSISTED_CORP_AUTH_CHAR', authName);
    console.log("✅ SUCCESS: Saved " + authName + " to the Fast-Path Cache.");
  } else {
    console.error("❌ FAILED: Could not find Corp Auth Character.");
  }
}

// ==========================================================================================
// UTILITIES (GAS-SAFE)
// ==========================================================================================

function FORCE_RESET_CACHES() {
  const props = PropertiesService.getScriptProperties();
  props.deleteProperty('GESI_PERSISTED_CORP_AUTH_CHAR');

  // RESET ALL JOURNAL ANCHORS
  props.deleteProperty('CORP_JOURNAL_DIV_RESUME');
  props.deleteProperty('CORP_JOURNAL_LAST_TRANSACTION_ID');
  props.deleteProperty('CORP_JOURNAL_LAST_ID_BUYS');  // New
  props.deleteProperty('CORP_JOURNAL_LAST_ID_SELLS'); // New
  props.deleteProperty('CORP_JOURNAL_PHASE');

  console.log("✅ ALL CACHES AND ANCHORS FLUSHED.");
}


/**
 * Utility function to read all data from a sheet (rows 2+) and return header map.
 * @param {GoogleAppsScript.Spreadsheet.Spreadsheet} ss
 * @param {string} sheetName
 */
function _getData_(ss, sheetName) { // ADDED ss ARGUMENT
  var sh = ss.getSheetByName(sheetName); // USE ss ARGUMENT
  if (!sh) throw new Error('Missing sheet: ' + sheetName);
  var vals = sh.getDataRange().getValues();

  // ROBUSTNESS FIX: Check for empty data before accessing header row (A1 is excluded from getDataRange if only headers exist)
  if (vals.length < 1) {
    return { sh: sh, header: [], rows: [], h: {} };
  }

  var header = vals[0] || [];
  var rows = vals.slice(1);
  var h = {};
  for (var i = 0; i < header.length; i++) { h[String(header[i]).trim()] = i; } // 0-based index map

  return { sh: sh, header: header, rows: rows, h: h };
}


/**
 * Nuclear Rewrite: Forces the sheet to match the data schema.
 */
function _rewriteData_(sh, header, rows) {
  // 1. Clear everything (Headers + Data)
  sh.clear();

  // 2. Set the correct headers
  sh.getRange(1, 1, 1, header.length).setValues([header]).setFontWeight("bold");

  // 3. Write data if it exists
  if (rows && rows.length > 0) {
    sh.getRange(2, 1, rows.length, header.length).setValues(rows);
  }
}

/**
 * Historical Ledger: Appends new rows to the bottom without destroying history.
 */
function _appendData_(sh, header, rows) {
  // 1. If the sheet is completely empty, write the headers first
  if (sh.getLastRow() === 0) {
    sh.getRange(1, 1, 1, header.length).setValues([header]).setFontWeight("bold");
  }

  // 2. Append the new data to the bottom safely
  if (rows && rows.length > 0) {
    const nextRow = sh.getLastRow() + 1;
    const requiredRows = nextRow + rows.length - 1;
    const maxRows = sh.getMaxRows();

    // --- THE GRID CRASH FIX ---
    // If the data is taller than the remaining grid, expand the sheet first
    if (requiredRows > maxRows) {
      sh.insertRowsAfter(maxRows, (requiredRows - maxRows) + 10); // Add what's needed + 10 row buffer
    }

    sh.getRange(nextRow, 1, rows.length, header.length).setValues(rows);
  }
}

/**
 * Resets the Loot Delta Snapshot. 
 * Forces the next run to treat ALL current loot in the external sheet as 'New'
 * and import it to the ledger.
 * WARNING: This may cause duplicates if the data is already in the ledger!
 */
function resetLootSnapshot() {
  const PROP_KEY = 'raw_loot:snapshot:v2'; // Must match SNAP_KEY in GESI Extentions.js
  const props = PropertiesService.getDocumentProperties();

  const lock = LockService.getScriptLock();
  if (lock.tryLock(5000)) {
    try {
      props.deleteProperty(PROP_KEY);
      Logger.log("✅ Loot Snapshot Reset. Next run will import all external quantities as new deltas.");
      if (typeof SpreadsheetApp !== 'undefined') SpreadsheetApp.getUi().alert("Success: Loot Snapshot Reset.");
    } catch (e) {
      Logger.log("❌ Error resetting snapshot: " + e.message);
    } finally {
      lock.releaseLock();
    }
  } else {
    Logger.log("⚠️ Could not acquire lock. Try again.");
  }
}



/**
 * Master Sync Controller
 */
function TransactionsAndJournalSync(ss) {
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();

  const bufferSheet = ss.getSheetByName("_Internal_Ledger_Buffer");
  if (!bufferSheet) {
    console.error("Critical: _Internal_Ledger_Buffer sheet is missing.");
    return true;
  }

  try {
    // Let the wrappers do their job. The Feeders handle their own cache internally.
    const txResult = executeWithWaitLock(() => Feed_Transactions_To_Buffer(ss, bufferSheet), 'Feed_Transactions_To_Buffer', 300000);
    const journalResult = executeWithWaitLock(() => Feed_Journal_To_Buffer(ss, bufferSheet), 'Feed_Journal_To_Buffer', 300000);

    // 1. Check for HARD FAILURES
    if (txResult?.success !== true || journalResult?.success !== true) {
      console.error("Ledger Sync gracefully deferred due to feeder error.");

      if (txResult?.success !== true) {
        console.error("[TXN Error]:", txResult?.error || "Lock Timeout / Unknown");
      }
      if (journalResult?.success !== true) {
        console.error("[Journal Error]:", journalResult?.error || "Lock Timeout / Unknown");
      }

      return true;
    }

    // 2. Check for ACTUAL DATA ADDED
    if (txResult.rowsAdded > 0 || journalResult.rowsAdded > 0) {
      processInternalBuffer(ss, bufferSheet);
    } else {
      console.log("No new transactions or journal entries.");
    }

    return true;

  } catch (e) {
    console.error("Ledger Sync fatal error:", e);
    return true;
  }
}

function Reset_Sync_Anchors() {
  const SCRIPT_PROP = PropertiesService.getScriptProperties();

  // Nuke the bookmarks completely to force maximum rewind.
  SCRIPT_PROP.setProperty('CORP_LAST_TRANSACTION_ID', '0');
  SCRIPT_PROP.setProperty('CORP_LAST_JOURNAL_ID', '0');

  // --- NEW: Wipe the ESI cache gatekeepers ---
  SCRIPT_PROP.deleteProperty('EXP_CORP_JOURNAL');
  SCRIPT_PROP.deleteProperty('EXP_CORP_TRANSACTIONS');

  // Lift the maintenance lock.
  SCRIPT_PROP.setProperty(GLOBAL_STATE_KEY, 'RUNNING');

  console.log("Anchors set to 0. ESI Cache cleared. Maintenance Lock lifted. Run Master Sync now.");
}



function Feed_Journal_To_Buffer(ss, bufferSheet) {
  const log = LoggerEx.withTag('JOURNAL_FEEDER');
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const LAST_JOURNAL_KEY = 'CORP_LAST_JOURNAL_ID';
  const CACHE_KEY = 'EXP_CORP_JOURNAL';

  const storedExpires = Number(SCRIPT_PROP.getProperty(CACHE_KEY) || 0);
  if (Date.now() < storedExpires) {
    log.info("Within ESI cache window. Skipping fetch.");
    return { success: true, rowsAdded: 0, error: null };
  }

  // Accept passed sheet, or fall back to finding it if run manually
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  bufferSheet = bufferSheet || ss.getSheetByName("_Internal_Ledger_Buffer");
  if (!bufferSheet) {
    log.error("Missing _Internal_Ledger_Buffer sheet.");
    return { success: false, rowsAdded: 0, error: "Missing _Internal_Ledger_Buffer sheet." };
  }

  // 1. Quota Circuit Breaker
  if (ESI.isLocked()) {
    log.error("Sync aborted: ESI Circuit Locked.");
    return { success: false, rowsAdded: 0, error: "ESI Circuit Locked." };
  }

  const authToon = getCorpAuthChar(ss);
  const authClient = GESI.getClient(authToon);
  let lastProcessedId = Number(SCRIPT_PROP.getProperty(LAST_JOURNAL_KEY) || 0);

  // 2. ESI Module Integration
  const service = ESI.forEndpoint(authClient, 'corporations_corporation_wallets_division_journal', {
    onLock: () => SCRIPT_PROP.setProperty('DAILY_QUOTA_EXHAUSTED', 'true')
  });

  const result = service.get({ division: 3 });

  if (result.headers) {
    const expHeader = result.headers['Expires'] || result.headers['expires'];
    if (expHeader) {
      SCRIPT_PROP.setProperty(CACHE_KEY, new Date(expHeader).getTime().toString());
    }
  }
  // 3. Centralized Error Handling
  if (result.error) {
    log.error(`ESI Module Failure: ${result.error}`);
    return { success: false, rowsAdded: 0, error: result.error };
  }

  // 4. Process Data
  let newEntries = (Array.isArray(result.data) ? result.data : [])
    .filter(j => j.id > lastProcessedId && j.ref_type !== 'market_escrow');

  if (newEntries.length === 0) {
    log.info("No new (valid) journal entries to buffer.");
    return { success: true, rowsAdded: 0, error: null };
  }

  // 5. Sort and Map to Buffer Rows
  newEntries.sort((a, b) => a.id - b.id);
  const NOW = new Date().getTime();

  const bufferRows = newEntries.map(j => [
    Number(j.id),
    JSON.stringify({ data: { ...j, source: 'JOURNAL' }, status: 'WAITING', ts: NOW }),
    NOW
  ]);

  // 6. Commit to Sheet
  const startRow = Math.max(2, bufferSheet.getLastRow() + 1);
  bufferSheet.getRange(startRow, 1, bufferRows.length, 3).setValues(bufferRows);

  // 7. Update Anchor
  SCRIPT_PROP.setProperty(LAST_JOURNAL_KEY, String(newEntries[newEntries.length - 1].id));

  log.info(`Parked ${bufferRows.length} new valid journal entries in the Waiting Room.`);
  return { success: true, rowsAdded: bufferRows.length, error: null };
}

function Feed_Transactions_To_Buffer(ss, bufferSheet) {
  const log = LoggerEx.withTag('TXN_FEEDER');
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const LAST_TXN_KEY = 'CORP_LAST_TRANSACTION_ID';
  const CACHE_KEY = 'EXP_CORP_TRANSACTIONS';

  const storedExpires = Number(SCRIPT_PROP.getProperty(CACHE_KEY) || 0);
  if (Date.now() < storedExpires) {
    log.info("Within ESI cache window. Skipping fetch.");
    return { success: true, rowsAdded: 0, error: null };
  }

  // Accept passed sheet, or fall back
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  bufferSheet = bufferSheet || ss.getSheetByName("_Internal_Ledger_Buffer");
  if (!bufferSheet) {
    log.error("Missing _Internal_Ledger_Buffer sheet.");
    return { success: false, rowsAdded: 0, error: "Missing _Internal_Ledger_Buffer sheet." };
  }

  // Check circuit state before attempting network I/O
  if (ESI.isLocked()) {
    log.error("Sync aborted: ESI Circuit Locked.");
    return { success: false, rowsAdded: 0, error: "ESI Circuit Locked." };
  }

  const authToon = getCorpAuthChar(ss);
  const lastProcessedId = Number(SCRIPT_PROP.getProperty(LAST_TXN_KEY) || 0);

  // UPGRADE: Utilize ESI module
  const authClient = GESI.getClient(authToon);
  const service = ESI.forEndpoint(authClient, 'corporations_corporation_wallets_division_transactions', {
    onLock: () => log.error("Quota lock triggered during Transaction fetch.")
  });

  const result = service.get({ division: 3 });
  if (result.headers) {
    const expHeader = result.headers['Expires'] || result.headers['expires'];
    if (expHeader) {
      SCRIPT_PROP.setProperty(CACHE_KEY, new Date(expHeader).getTime().toString());
    }
  }
  // Handle errors
  if (result.error) {
    if (result.error === "LOCKED") {
      SCRIPT_PROP.setProperty('DAILY_QUOTA_EXHAUSTED', 'true');
    }
    log.error(`ESI Module Failure: ${result.error}`);
    return { success: false, rowsAdded: 0, error: result.error };
  }

  // Process data
  let newTxns = (Array.isArray(result.data) ? result.data : [])
    .filter(t => t.transaction_id > lastProcessedId);

  if (newTxns.length === 0) {
    log.info("No new transactions to buffer.");
    return { success: true, rowsAdded: 0, error: null };
  }

  newTxns.sort((a, b) => a.transaction_id - b.transaction_id);
  const NOW = new Date().getTime();

  const bufferRows = newTxns.map(t => [
    Number(t.transaction_id),
    JSON.stringify({ data: { ...t, source: 'TRANSACTION' }, tax: 0, status: 'WAITING', ts: NOW }),
    NOW
  ]);

  const startRow = Math.max(2, bufferSheet.getLastRow() + 1);
  bufferSheet.getRange(startRow, 1, bufferRows.length, 3).setValues(bufferRows);

  SCRIPT_PROP.setProperty(LAST_TXN_KEY, String(newTxns[newTxns.length - 1].transaction_id));

  log.info(`Parked ${bufferRows.length} new transactions in the Waiting Room.`);
  return { success: true, rowsAdded: bufferRows.length, error: null };
}

function processInternalBuffer(ss) {
  const log = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('BUFFER_PROCESS') : console;

  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  const bufferSheet = ss.getSheetByName("_Internal_Ledger_Buffer");
  if (!bufferSheet) return;

  const lastRow = bufferSheet.getLastRow();
  if (lastRow <= 1) {
    log.info("Buffer is empty. Nothing to process.");
    return;
  }

  // Single bulk read
  const rawRange = bufferSheet.getRange(2, 1, lastRow - 1, 3);
  const data = rawRange.getValues();

  const pending = new Map();
  const parsedRows = [];

  // --- 1. SINGLE-PARSE & GROUPING PHASE ---
  for (let i = 0; i < data.length; i++) {
    const row = data[i];
    if (!row[0]) continue;

    let entry;
    try {
      entry = JSON.parse(row[1]);
    } catch (e) {
      continue;
    }
    const d = entry.data;

    const isTx = (d.source === 'TRANSACTION');
    const isJournal = (d.source === 'JOURNAL');

    let id = 0;
    if (isTx) {
      id = Math.floor(Number(d.transaction_id || 0));
    } else if (isJournal) {
      const cType = String(d.context_id_type || "").toLowerCase();
      if (cType === 'transaction_id' || cType === 'market_transaction_id') {
        id = Math.floor(Number(d.context_id || 0));
      }
    }

    if (!id) continue;

    parsedRows.push({ originalRow: row, id: id, d: d });

    if (!pending.has(id)) pending.set(id, { tx: null, journalFound: false, journalAmount: 0, ts: entry.ts });
    const record = pending.get(id);

    if (isTx) {
      record.tx = d;
    } else if (isJournal) {
      if (['market_transaction'].includes(d.ref_type)) {
        record.journalFound = true;
        record.journalAmount = Number(d.amount || 0);
      }
    }
  }

  // --- 2. PROCESSING PHASE ---
  const sells = [];
  const buys = [];
  const processedIds = new Set();
  const LEDGER_KEYS = ['date', 'type_id', 'source', 'contract_id', 'char'];
  const ONE_HOUR_MS = 60 * 60 * 1000;
  const CURRENT_TIME = Date.now();

  pending.forEach((p, id) => {
    if (!p.tx) return;

    const finalUnitValue = Number(p.tx.unit_price);
    if (finalUnitValue <= 0) return;

    const cleanDate = String(p.tx.date).substring(0, 16).replace('T', ' ');
    const ledgerObj = {
      date: cleanDate,
      type_id: p.tx.type_id,
      qty: Number(p.tx.quantity),
      unit_value_filled: finalUnitValue,
      source: 'TRANSACTION',
      contract_id: String(id),
      char: "Corp Wallet"
    };

    // PATH A: Perfect Journal Match
    if (p.journalFound) {
      const isCorpPurchase = (p.journalAmount <= 0);
      if (isCorpPurchase) buys.push(ledgerObj);
      else sells.push(ledgerObj);

      processedIds.add(String(id));
    }
    // PATH B: THE FALLBACK (Escrow / Aggregation bypass)
    else {
      // How long has this transaction been waiting in the buffer?
      const timeWaiting = CURRENT_TIME - p.ts;

      // If it's been waiting over an hour, the Journal entry isn't coming.
      // Since sell orders don't use escrow, a missing journal entry on a buy book (is_buy === true) 
      // means it was 100% funded by your market_escrow lockup.
      if (timeWaiting > ONE_HOUR_MS && p.tx.is_buy === true) {
        buys.push(ledgerObj);
        processedIds.add(String(id));
        // Optional: log.info(`Fallback triggered: Forced TX ${id} to Material Ledger.`);
      }
    }
  });

  // --- 3. UPSERT & HIGH-SPEED CLEANUP ---
  let needsWakeUp = false;
  try {
    if (typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

    if (sells.length > 0) ML.forSheet("Sales_Ledger").upsert(LEDGER_KEYS, sells, true, false);
    if (buys.length > 0) ML.forSheet("Material_Ledger").upsert(LEDGER_KEYS, buys, true, false);

    const MAX_AGE_MS = 3 * 24 * 60 * 60 * 1000; // 3 Days
    const NOW = Date.now();
    const remainingRows = [];

    for (let i = 0; i < parsedRows.length; i++) {
      const item = parsedRows[i];
      if (item.d.date) {
        const eveTime = new Date(item.d.date).getTime();
        if (!isNaN(eveTime) && (NOW - eveTime > MAX_AGE_MS)) continue;
      }
      if (!processedIds.has(String(item.id))) {
        remainingRows.push(item.originalRow);
      }
    }

    rawRange.clearContent();
    if (remainingRows.length > 0) {
      bufferSheet.getRange(2, 1, remainingRows.length, 3).setValues(remainingRows);
    }

    log.info(`Execution Summary - Held: ${remainingRows.length} | Buys: ${buys.length} | Sells: ${sells.length}`);

  } finally {
    if (needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
  }
}

function healNegativeQuantities(ss) {
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  const sheetsToFix = ["Sales_Ledger"];
  let totalHealed = 0;
  let needsWakeUp = false;

  try {
    // 1. Use YOUR native anesthesia
    if (typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

    for (const sheetName of sheetsToFix) {
      const sheet = ss.getSheetByName(sheetName);
      if (!sheet) {
        console.log(`Sheet ${sheetName} not found, skipping.`);
        continue;
      }

      // Just grab the header row to find where 'qty' lives
      const headers = sheet.getRange(1, 1, 1, sheet.getLastColumn()).getValues()[0];
      const qtyColIdx = headers.indexOf('qty') + 1; // +1 because getRange is 1-indexed

      if (qtyColIdx === 0) {
        console.log(`Column 'qty' not found in ${sheetName}, skipping.`);
        continue;
      }

      const lastRow = sheet.getLastRow();
      if (lastRow < 2) continue;

      // 2. SURGICAL STRIKE: Grab ONLY the qty column data (row 2 down)
      const qtyRange = sheet.getRange(2, qtyColIdx, lastRow - 1, 1);
      const qtyValues = qtyRange.getValues();
      let sheetHealedCount = 0;

      for (let i = 0; i < qtyValues.length; i++) {
        const rawQty = qtyValues[i][0];

        if (typeof rawQty === 'number' && rawQty < 0) {
          qtyValues[i][0] = Math.abs(rawQty);
          sheetHealedCount++;
        } else if (typeof rawQty === 'string' && String(rawQty).trim().startsWith('-')) {
          const parsed = Number(String(rawQty).replace(/,/g, ''));
          if (!isNaN(parsed) && parsed < 0) {
            qtyValues[i][0] = Math.abs(parsed);
            sheetHealedCount++;
          }
        }
      }

      // 3. Write ONLY the qty column back
      if (sheetHealedCount > 0) {
        qtyRange.setValues(qtyValues);
        console.log(`Fixed ${sheetHealedCount} negative quantities in ${sheetName}.`);
        totalHealed += sheetHealedCount;
      } else {
        console.log(`No negative quantities found in ${sheetName}.`);
      }
    }
  } finally {
    // 4. Safely wake the sheet up using your native function
    if (needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
  }

  console.log(`[CLEANUP COMPLETE] Successfully converted ${totalHealed} negative entries to positive values.`);
}

function Surgical_Ledger_Fix() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const salesSheet = ss.getSheetByName("Sales_Ledger");
  const log = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('SURGEON') : console;

  log.info("Spinning up the hunter-killer script...");

  // 1. Fetch recent JOURNAL entries to find the 0-ISK Escrow anomalies
  const authToon = getCorpAuthChar(ss);
  const authClient = GESI.getClient(authToon);
  const service = ESI.forEndpoint(authClient, 'corporations_corporation_wallets_division_journal');

  const result = service.get({ division: 3 });
  if (result.error) {
    log.error("ESI connection failed. Aborting surgery: " + result.error);
    return;
  }

  // Find all market_transactions where amount is exactly 0 (Escrowed Buy Orders)
  const zeroIskPurchaseIds = new Set(
    result.data
      .filter(j => j.ref_type === 'market_transaction' && Number(j.amount || 0) === 0)
      .map(j => String(j.context_id))
  );

  if (zeroIskPurchaseIds.size === 0) {
    log.info("Could not find any 0-ISK transactions in recent journal history. They might be too old to fetch.");
    return;
  }

  // 2. Scan the Sales Ledger and nuke the impostors
  const data = salesSheet.getDataRange().getValues();
  const headers = data[0];
  const contractIdCol = headers.findIndex(h => String(h).trim() === "contract_id");

  if (contractIdCol === -1) {
    log.error("Could not find 'contract_id' column in Sales_Ledger.");
    return;
  }

  let deletedCount = 0;
  for (let i = data.length - 1; i > 0; i--) {
    const rowId = String(data[i][contractIdCol]);

    // If the Sales Ledger row ID matches a 0-ISK Purchase
    if (zeroIskPurchaseIds.has(rowId)) {
      salesSheet.deleteRow(i + 1);
      deletedCount++;
    }
  }

  log.info(`Surgery complete. Vaporized ${deletedCount} misclassified Buy Orders from the Sales_Ledger.`);

  // 3. Reset anchors so Master Sync processes them properly
  Reset_Sync_Anchors();
  log.info("Anchors reset. Run Master Sync to properly route them to the Material Ledger.");
}


function Recover_All_Historical_Data() {
  const log = LoggerEx.withTag('RECOVERY');
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const bufferSheet = ss.getSheetByName("_Internal_Ledger_Buffer");
  const client = GESI.getClient(getCorpAuthChar(ss));

  const bufferRows = [];
  const NOW = new Date().getTime();

  log.info("Starting brute-force Journal recovery...");
  client.setFunction('corporations_corporation_wallets_division_journal');
  let page = 1;
  while (true) {
    let req = client.buildRequest({ division: 3, page: page });
    let resp = UrlFetchApp.fetch(req.url, { method: 'get', headers: req.headers, muteHttpExceptions: true });

    if (resp.getResponseCode() !== 200) break;
    let data = JSON.parse(resp.getContentText());
    if (!data || data.length === 0) break;

    data.forEach(j => {
      // FIX: Added ts: NOW inside the JSON object
      bufferRows.push([String(j.id), JSON.stringify({ data: { ...j, source: 'JOURNAL' }, status: 'RECOVERED', ts: NOW }), NOW]);
    });
    log.info(`Fetched Journal Page ${page} (${data.length} records)`);
    page++;
  }

  log.info("Starting brute-force Transaction recovery...");
  client.setFunction('corporations_corporation_wallets_division_transactions');
  let fromId = null;
  while (true) {
    let params = { division: 3 };
    if (fromId) params.from_id = fromId; // This is the crucial fix for Transactions

    let req = client.buildRequest(params);
    let resp = UrlFetchApp.fetch(req.url, { method: 'get', headers: req.headers, muteHttpExceptions: true });

    if (resp.getResponseCode() !== 200) break;
    let data = JSON.parse(resp.getContentText());
    if (!data || data.length === 0) break;

    data.forEach(t => {
      // FIX: Added ts: NOW inside the JSON object
      bufferRows.push([String(t.transaction_id), JSON.stringify({ data: { ...t, source: 'TRANSACTION' }, status: 'RECOVERED', ts: NOW }), NOW]);
    });

    // Find the oldest ID in this batch to walk backward on the next loop
    let oldestIdInBatch = Math.min(...data.map(t => t.transaction_id));
    fromId = oldestIdInBatch;
    log.info(`Fetched Transactions down to ID ${fromId} (${data.length} records)`);
  }

  // Dump it all into the buffer at once
  if (bufferRows.length > 0) {
    const startRow = Math.max(2, bufferSheet.getLastRow() + 1);
    bufferSheet.getRange(startRow, 1, bufferRows.length, 3).setValues(bufferRows);
    log.info(`SUCCESS: Dumped ${bufferRows.length} historical records into the Buffer.`);
  } else {
    log.info("No data found to recover.");
  }
}

/**
 * CALCULATE ESI CACHE TTL
 * Returns seconds remaining until ESI refresh.
 */
function _getEsiCacheTTL(response) {
  const headers = response.getHeaders();
  const expires = headers['Expires'] || headers['expires'];

  if (!expires) return 3600; // Default to 1 hour if header is missing

  const now = new Date().getTime();
  const expiry = new Date(expires).getTime();
  const secondsLeft = Math.floor((expiry - now) / 1000);

  // Google CacheService limit is 21600 (6 hours). ESI is usually 3600.
  return Math.max(0, Math.min(secondsLeft, 21600));
}

function _fetchCorpOrdersConcurrently(authName, force = false) {
  const log = LoggerEx ? LoggerEx.withTag('CORP_ORDERS') : console;
  const STANDARD_ORDER_HEADERS = [
    "duration", "escrow", "is_buy", "issued", "issued_by",
    "location_id", "min_volume", "order_id", "price", "range",
    "region_id", "type_id", "volume_remain", "volume_total", "wallet_division"
  ];

  // --- 1. CHECK API LOCKOUT FIRST ---
  if (typeof ESI !== 'undefined' && ESI.isLocked()) {
    log.warn("Quota dead. ESI fetch aborted.");
    return { status: "LOCKED", message: "ESI quota locked", data: null };
  }

  // --- 2. INTERNAL EXPIRE FLAG CHECK ---
  const props = PropertiesService.getScriptProperties();
  const storedExpires = Number(props.getProperty('CORP_ORDERS_EXPIRES') || 0);

  if (!force && Date.now() < storedExpires) {
    log.info(`Corp Orders: Cache valid. Skipping ESI fetch. Next valid fetch after: ${new Date(storedExpires).toUTCString()}`);
    return { status: "SKIPPED", message: "Cache valid, fetch skipped", data: null };
  }

  // 3. Resolve Auth Client & Corp ID
  const authClient = GESI.getClient(authName);
  if (!authClient) {
    log.error(`[CRITICAL] GESI client not found for token: '${authName}'`);
    return { status: "ERROR", message: "Client not found", data: [STANDARD_ORDER_HEADERS] };
  }

  const charData = GESI.getCharacterData ? GESI.getCharacterData(authName) : null;
  const corpId = charData ? charData.corporation_id : null;
  if (!corpId) {
    log.error(`[ERROR] Could not resolve Corporation ID for '${authName}'`);
    return { status: "ERROR", message: "Corp ID missing", data: [STANDARD_ORDER_HEADERS] };
  }

  // 4. Execution (The fetch)
  const endpoint = ESI.forEndpoint(authClient, 'corporations_corporation_orders');
  const result = endpoint.get({ corporation_id: corpId });

  // 5. Validate result
  if (!result || result.error) {
    const msg = `Fetch failed: ${result ? result.error : "No result returned"}`;
    log.error(`[ERROR] ${msg}`);
    return { status: "ERROR", message: msg, data: [STANDARD_ORDER_HEADERS] };
  }

  // --- 6. THE EXPIRE PROPERTY GATE ---
  let cacheExpiryStr = "Unknown";
  if (result.headers) {
    const expiresHeader = result.headers['Expires'] || result.headers['expires'];
    if (expiresHeader) {
      cacheExpiryStr = expiresHeader;
      props.setProperty('CORP_ORDERS_EXPIRES', new Date(expiresHeader).getTime().toString());
      log.info(`Updated Corp Orders Expiry cache: ${expiresHeader}`);
    }
  }

  // --- 7. OPTIMIZED FORMATTER ---
  const NUMERIC_KEYS = new Set(["price", "volume_remain", "volume_total", "type_id"]);

  const formatRow = (obj) => STANDARD_ORDER_HEADERS.map(key => {
    const val = obj[key];
    if (val === undefined || val === null) return "";

    if (key === "issued") return new Date(val);

    if (key === "is_buy") {
      const buyFlag = obj.is_buy_order ?? obj.is_buy;
      return (buyFlag === true || buyFlag === 1 || String(buyFlag).toLowerCase() === "true");
    }

    if (NUMERIC_KEYS.has(key)) return Number(val) || 0;

    return val;
  });

  // 8. Successful Return
  return {
    status: "SUCCESS",
    message: `Fetched ${result.data.length} orders. Next expiry: ${cacheExpiryStr}`,
    data: [STANDARD_ORDER_HEADERS, ...result.data.map(formatRow)]
  };
}


/**
 * Reads external loot sheet, filters for non-null items, and sorts the result.
 * This completely replaces the slow QUERY(IMPORTRANGE()) formula.
 * @returns {Object|null} { header: string[], rows: any[][], h: Object } or null on failure.
 */
function _fetchProcessedLootData() {
  const log = LoggerEx.withTag('LOOT_SYNC');

  try {
    // 1. Open external sheet
    const externalSs = SpreadsheetApp.openById(EXTERNAL_LOOT_SHEET_ID);
    const sourceSheetName = EXTERNAL_LOOT_RANGE.split('!')[0];
    const sourceRange = EXTERNAL_LOOT_RANGE.split('!')[1];

    if (!externalSs) {
      log.error('External Loot Sheet not found.', { id: EXTERNAL_LOOT_SHEET_ID });
      return null;
    }

    // 2. Read the entire required range from the external source
    const externalSheet = externalSs.getSheetByName(sourceSheetName);
    if (!externalSheet) {
      log.error('External Loot Sheet not found.', { name: sourceSheetName });
      return null;
    }

    // Use the specified range (A:D in this case)
    const values = externalSheet.getRange(sourceRange).getValues();

    if (values.length < 2) { // Need at least header + 1 row
      log.warn('External loot source returned insufficient data (less than 1 data row).');
      return { sh: externalSheet, header: values[0] || [], rows: [], h: {} };
    }

    const header = values[0];
    let rows = values.slice(1);

    // Determine which column is Col1 (the first column, index 0)
    const Col1_Index = 0;

    // 3. Filter: WHERE Col1 IS NOT NULL
    const filteredRows = rows.filter(row => row[Col1_Index] != null && row[Col1_Index] !== "");

    // 4. Sort: Order By Col1 DESC
    filteredRows.sort((a, b) => {
      const valA = a[Col1_Index];
      const valB = b[Col1_Index];

      // Simple descending comparison (assumes sortable data type)
      if (valA > valB) return -1;
      if (valA < valB) return 1;
      return 0;
    });

    log.info('Successfully fetched, filtered, and sorted external loot data.', { rows: filteredRows.length });

    // 5. Return in the same structure as _getData_
    const h = {};
    for (let i = 0; i < header.length; i++) { h[String(header[i]).trim()] = i; } // 0-based index map

    return { sh: externalSheet, header: header, rows: filteredRows, h: h };

  } catch (e) {
    log.error('Failed to fetch and process external loot data:', e);
    return null; // Return null on any catastrophic failure (Sheet/File not found)
  }
}


function _isoDate(d) {
  if (!d) return ""; // Do not hallucinate 'Now' for blank ESI dates
  const validDate = new Date(d);
  return !isNaN(validDate.getTime()) ? validDate : "";
}

function FORCE_RESCAN_LAST_YEAR() {
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const LAST_TXN_KEY = 'CORP_LAST_TRANSACTION_ID';

  // EVE Transaction IDs are sequential. 
  // If your current ID is, say, 6,800,000,000, 
  // one year ago was roughly 5,500,000,000.
  const ONE_YEAR_AGO_ID = "5500000000";

  SCRIPT_PROP.setProperty(LAST_TXN_KEY, ONE_YEAR_AGO_ID);
  console.log("Anchor reset to " + ONE_YEAR_AGO_ID + ". The next maintenance tick will now fetch historical data.");
}

function _toIntOrNull(v) {
  if (v == null) return null;
  var s = String(v).trim().replace(/[^\d]/g, '');
  if (!s) return null;
  var n = parseInt(s, 10);
  return (Number(n) === n && isFinite(n)) ? n : null;
}

/** Reads a config value from a Named Range, falling back to a default value. */
function _getNamedOr_(name, fallback) {
  try {
    const ss = SpreadsheetApp.getActiveSpreadsheet();
    const r = ss.getRangeByName(name);
    if (!r) return fallback;
    const v = String(r.getValue()).trim();
    return v !== '' ? v : fallback;
  } catch (e) { return fallback; }
}


// Lookback days resolver (Named Range "LOOKBACK_DAYS" -> default)
function getLookbackDays(ss) { // ADDED ss ARGUMENT
  ss = ss || SpreadsheetApp.getActiveSpreadsheet(); // Fallback to ensure 'ss' is defined
  var v = null;
  try {
    var nr = ss.getRangeByName('LOOKBACK_DAYS');
    if (nr) v = nr.getValue();
  } catch (_) { }
  var n = parseInt(v, 10);
  if (!(Number(n) === n && isFinite(n))) n = CONTRACT_LOOKBACK_DAYS;
  if (n < 1) n = 1;
  if (n > 365) n = 365;
  return n;
}

/* Per-DOCUMENT cache for authenticated character names */
function getCharNamesFast() {
  // NEW: Return cached value if available during this execution
  if (_cachedAuthNames) {
    return _cachedAuthNames;
  }

  // Directly call the global GESI function. GESI handles its own caching
  // via ScriptProperties or other mechanisms.
  var namesFn =
    (GESI && typeof GESI.getAuthenticatedCharacterNames === 'function')
      ? GESI.getAuthenticatedCharacterNames
      : (typeof getAuthenticatedCharacterNames === 'function'
        ? getAuthenticatedCharacterNames
        : null);

  if (!namesFn) throw new Error('getAuthenticatedCharacterNames not found (GESI or global).');

  const names = namesFn() || [];
  _cachedAuthNames = names; // Cache for rest of execution
  return names;
}

// Resolve corp auth character (override -> GESI.name -> NamedRange/Utility -> first authed)
function getCorpAuthChar(ss) { // ADDED ss ARGUMENT
  var log = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('GESI') : console;
  // --- PHASE 1: FASTEST EXIT (In-Memory Cache / Persistent Property) ---
  if (_cachedAuthChar) {
    return _cachedAuthChar;
  }

  const props = PropertiesService.getScriptProperties();
  const persistedChar = props.getProperty(_CORP_AUTH_CHAR_PROP);

  if (persistedChar) {
    _cachedAuthChar = persistedChar;
    return persistedChar;
  }

  // --- CUSTOM FUNCTION SAFETY CHECK ---
  // If we are in a custom function and have no cache, DO NOT try the slow path.
  if (!ss) {
    try {
      // This explicitly throws an error when run from a sheet cell
      SpreadsheetApp.getActiveRange();
    } catch (e) {
      // The error proves we are in a custom function! Bail out fast.
      return (GESI && GESI.name) || '';
    }
  }

  // --- PHASE 2: EXPENSIVE RESOLUTION (Sheet I/O / API Calls) ---
  const SAFE_CONSOLE_SHIM = {
    log: console.log,
    info: console.log, // <-- CRITICAL FIX: Ensures log.info() is callable
    warn: console.warn,
    error: console.error,
    startTimer: () => ({ stamp: () => { } })
  };
  const GESI_LOG = (typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('GESI_AUTH') : SAFE_CONSOLE_SHIM);
  const t = GESI_LOG.startTimer('getCorpAuthChar_SlowPath');

  try {

    const spreadsheet = ss || SpreadsheetApp.getActiveSpreadsheet(); // Fallback if ss is null/undefined
    log.info("Checking for Authized Corp Character (SLOW PATH)");

    // *** NEW: Spreadsheet Latency Check ***
    if (typeof _measureSpreadsheetLatency !== 'undefined') {
      const ssLatency = _measureSpreadsheetLatency();
      log.info(`[PERF] Spreadsheet Latency at start of SLOW PATH: ${ssLatency}ms`);
    }
    // *** END NEW ***

    var desired = "";

    // Helper function optimized for speed by caching Named Range lookups
    function _resolve(sh, spec) {
      if (!spec) return null;
      spec = String(spec).trim();

      // 1. Check value cache first (Fastest)
      if (_cachedNamedRanges[spec] !== undefined) {
        return _cachedNamedRanges[spec] != null ? String(_cachedNamedRanges[spec]).trim() : null;
      }

      var got = null;

      // 2. Perform expensive Sheet API calls

      // 2a. Try Named range lookup
      try {
        var nr = sh.getRangeByName(spec);
        if (nr) got = nr.getValue();
      } catch (_) {
        // Ignore
      }

      // 2b. Try Sheet!A1 reference lookup if 2a failed
      if (got == null && spec.indexOf('!') > 0) {
        var cut = spec.indexOf('!');
        var shn = spec.slice(0, cut);
        var a1 = spec.slice(cut + 1);

        if (sh) {
          try {
            got = sh.getSheetByName(shn).getRange(a1).getValue();
          } catch (_) { }
        }
      }

      // 3. Cache the resulting value and return
      // Use null to indicate "not found" or "no value" explicitly in the cache
      const resultValue = got != null && got !== "" ? got : null;
      _cachedNamedRanges[spec] = resultValue;

      return resultValue != null ? String(resultValue).trim() : null;
    }

    // 1. Try config override (fast, no GESI)
    if (typeof CORP_AUTH_CHARACTER !== 'undefined' && CORP_AUTH_CHARACTER != null) {
      desired = _resolve(spreadsheet, CORP_AUTH_CHARACTER);
    }

    // Convert null result from _resolve back to empty string for subsequent checks
    if (desired === null) desired = "";

    // 2. Try GESI's internal default (fast, usually a PropertyService lookup)
    if (!desired && GESI && GESI.getMainCharacter) {
      desired = String(GESI.getMainCharacter()).trim();
    }

    // 3. Try secondary config location (fast, no GESI)
    if (!desired) {
      desired = _resolve(spreadsheet, 'CORP_AUTH_CHAR');
      if (desired === null) desired = ""; // Ensure result is not null
    }

    // --- OPTIMIZED FALLBACK LOGIC ---

    // 4. Verification/Fallback: Only execute the slow GESI check if needed.
    // This check relies on the newly optimized getCharNamesFast()
    var names = getCharNamesFast();
    var fallback = names[0] || "";

    if (!desired) {
      // Case 1: No name found via fast methods (Steps 1-3). Use the GESI fallback.
      desired = fallback;

    } else {
      // Case 2: A name was found via config.
      // We still need to verify this name is authenticated by GESI.

      // If the name from the config (desired) is not in the official list, revert to default.
      if (names.indexOf(desired) === -1) {
        log.warn('Corp auth override not in authenticated names; falling back', { wanted: desired, using: fallback, list: names });
        desired = fallback;
      }
    }


    log.debug('corp auth character', { using: desired });

    // --- PHASE 3: CACHE AND PERSIST ---
    if (desired) {
      _cachedAuthChar = desired;
      props.setProperty(_CORP_AUTH_CHAR_PROP, desired); // Persist for future fast runs
    }

    t.stamp('Auth_Resolved'); // <-- ADDED STAMP

    return desired;
  } catch (e) {
    // If an error occurs (e.g. network/GESI), rely on GESI.name fallback
    LoggerEx.withTag('GESI').error('getCorpAuthChar failed during slow path:', e);
    t.stamp('Auth_Failed'); // <-- ADDED STAMP
    return (GESI && GESI.name) || '';
  }
}

function _charIdMap(ss) {
  if (typeof _cachedCharIdMap !== 'undefined' && _cachedCharIdMap !== null) return _cachedCharIdMap;
  if (ESI.isLocked()) return {};

  const cache = CacheService.getScriptCache();
  const storedMap = cache.get('CORP_CHAR_MAP');
  if (storedMap) {
    _cachedCharIdMap = JSON.parse(storedMap);
    return _cachedCharIdMap;
  }

  const log = LoggerEx.withTag('CHAR_MAP');
  const authToon = getCorpAuthChar(ss);
  if (!authToon) return {};

  const charIdMap = {};
  const authClient = GESI.getClient(authToon);
  const charData = GESI.getCharacterData(authToon);

  try {
    // 1. Fetch Roster
    const rosterService = ESI.forEndpoint(authClient, 'corporations_corporation_members');
    const rosterRes = rosterService.get({ corporation_id: charData.corporation_id });

    if (rosterRes.error) throw new Error(rosterRes.error);

    // Inside _charIdMap(ss)
    const memberIds = Array.isArray(rosterRes.data) ? rosterRes.data.filter(Number.isFinite) : [];
    if (memberIds.length === 0) {
      log.warn("No ESI member IDs found. Skipping universe_names post batch.");
      _cachedCharIdMap = charIdMap;
      return charIdMap; // Graceful exit instead of throwing
    }
    // 2. Resolve Names via POST (WITH CHUNKING)
    const nameService = ESI.forEndpoint(authClient, 'universe_names');
    const CHUNK_SIZE = 1000;

    for (let i = 0; i < memberIds.length; i += CHUNK_SIZE) {
      const batch = memberIds.slice(i, i + CHUNK_SIZE);

      const nameRes = nameService.post({ ids: batch });

      if (nameRes.error) {
        log.error(`Name resolution failed at batch ${i}: ${nameRes.error}`);
        // We continue anyway so we don't lose the names we already successfully fetched
        continue;
      }

      if (Array.isArray(nameRes.data)) {
        nameRes.data.forEach(entry => {
          if (entry && entry.category === 'character' && entry.name && entry.id) {
            charIdMap[entry.name] = entry.id;
          }
        });
      }
    }
  } catch (e) {
    log.error('Error building character ID map:', e.message);
    const fallbackId = parseInt(_getNamedOr_('CORP_AUTH_CHAR_ID', null), 10);
    if (authToon && fallbackId && Number.isFinite(fallbackId)) charIdMap[authToon] = fallbackId;
  }

  _cachedCharIdMap = charIdMap;
  cache.put('CORP_CHAR_MAP', JSON.stringify(charIdMap), 21600);

  log.info(`Built and cached character ID map for ${Object.keys(charIdMap).length} members.`);
  return charIdMap;
}

// ==========================================================================================
// NORMALIZERS
//==========================================================================================

// Normalize CONTRACT LIST results -> [{ ch, c }]
function _normalizeCharContracts(res, names, idNameMap) {
  const LOG = Logger;
  var tuples = [];

  if (!res || !res.length) {
    LOG.warn('CHAR_NORM: No contract results found for normalization.');
    return tuples;
  }

  if (Array.isArray(res[0]) && (res[0].length === 0 || (res[0].length > 0 && typeof res[0][0] === 'object'))) {
    for (var a = 0; a < names.length; a++) {
      var arr = res[a] || [];
      var fetchingCharName = names[a] || '';

      for (var b = 0; b < arr.length; b++) {
        var cA = arr[b];
        if (!cA || typeof cA !== 'object') continue;
        if (cA.for_corporation === true) continue;

        // FIX: The contract belongs to the token holder pulling the endpoint.
        // Prevent other internal alts from stealing attribution.
        let chA = fetchingCharName;

        tuples.push({ ch: String(chA), c: cA });
      }
    }
    return tuples;
  }
  return tuples;
}

// Corp list: same mapping, but force auth name (corp lists usually lack char names)
function _normalizeCorpContracts(res, corpAuthName) {
  var tuples = [];
  if (!res || !res.length) return tuples;

  // Headerless rows (Positional Array Output)
  if (Array.isArray(res[0]) && typeof res[0][0] !== 'string') {
    for (var r = 0; r < res.length; r++) {
      var row = res[r], c = {};
      var n = Math.min(row.length, GESI_CONTRACT_COLS.length);
      for (var k = 0; k < n; k++) c[GESI_CONTRACT_COLS[k]] = row[k];
      // FIX: Force attribution to corpAuthName
      tuples.push({ ch: String(corpAuthName), c: c });
    }
    return tuples;
  }

  // Tabular (Header row)
  if (Array.isArray(res[0]) && typeof res[0][0] === 'string') {
    var hdr = res[0];
    for (var i = 1; i < res.length; i++) {
      var row2 = res[i]; if (!Array.isArray(row2)) continue;
      var c2 = {};
      for (var j = 0; j < hdr.length; j++) c2[String(hdr[j]).trim()] = row2[j];
      // FIX: Force attribution to corpAuthName
      tuples.push({ ch: String(corpAuthName), c: c2 });
    }
    return tuples;
  }

  // Flat objects (Most common GESI format)
  if (typeof res[0] === 'object') {
    for (var m = 0; m < res.length; m++) {
      var cB = res[m]; if (!cB || typeof cB !== 'object') continue;
      // FIX: Force attribution to corpAuthName, regardless of GESI data
      tuples.push({ ch: String(corpAuthName), c: cB });
    }
  }
  return tuples;
}

function normalizeItemRows(rows) {
  if (!rows || !rows.length) return [];

  return rows.map(x => {
    return {
      is_included: !!x.is_included,
      is_singleton: !!x.is_singleton,
      quantity: Number(x.quantity || x.qty || 0),
      type_id: Number(x.type_id || x.typeId || 0),
      // Mapped directly to top-level ESI keys as per the schema
      runs: Number(x.runs || 0),
      me: Number(x.material_efficiency || 0),
      te: Number(x.time_efficiency || 0)
    };
  });
}


/**
 * UPGRADED: Character Contract Item Fetcher
 * Now uses the centralized ESI module for quota management.
 */
function _fetchCharContractItems(charName, contractId) {
  const cid = _toIntOrNull(contractId);
  if (cid === null) return { error: "Invalid Contract ID", data: null };

  const authClient = GESI.getClient(charName);
  const service = ESI.forEndpoint(authClient, 'characters_character_contracts_contract_items');

  return service.get({ contract_id: cid });
}

/**
 * UPGRADED: Corporation Contract Item Fetcher
 * Now uses the centralized ESI module and correctly uses charName as the auth token.
 */
function _fetchCorpContractItems(charName, contractId) {
  const cid = _toIntOrNull(contractId);
  if (cid === null) return { error: "Invalid Contract ID", data: null };

  const authClient = GESI.getClient(charName);
  const service = ESI.forEndpoint(authClient, 'corporations_corporation_contracts_contract_items');

  return service.get({ contract_id: cid });
}


// Per-USER cached items (partition by scope + auth name; HEADERS shape)
function getContractItemsCached(charName, contractId, force, forCorp) {
  if (force === void 0) force = false;
  var log = LoggerEx.withTag('GESI');

  var cid = _toIntOrNull(contractId);
  if (cid == null) {
    log.warn('getContractItemsCached: invalid contract_id', { char: charName, contractId: contractId });
    return [];
  }

  var authName = forCorp ? getCorpAuthChar() : String(charName);
  var scope = forCorp ? 'corp' : 'char';

  var c = CacheService.getUserCache();
  var k = 'gesi:items:' + (forCorp ? ('CORP:' + authName) : authName) + ':' + cid + ':' + scope + ':hdr';
  if (!force) {
    var hit = c.get(k);
    if (hit) return JSON.parse(hit);
  }

  var items = forCorp
    ? _fetchCorpContractItems(authName, cid)
    : _fetchCharContractItems(authName, cid);

  c.put(k, JSON.stringify(items || []), GESI_TTL.items);
  return items || [];
}

// ==========================================================================================
// RAW SHEET FUNCTIONS (mirror the same signature/shape as invoke fetchers)
// ==========================================================================================
function raw_characters_character_contract_items(contract_id, charName) {
  const cid = _toIntOrNull(contract_id);
  if (cid === null) return [];

  const authClient = GESI.getClient(charName);
  const service = ESI.forEndpoint(authClient, 'characters_character_contracts_contract_items');
  const result = service.get({ contract_id: cid });

  return result.error ? [] : result.data;
}

function raw_corporations_corporation_contracts_contract_items(contract_id, charName) {
  const cid = _toIntOrNull(contract_id);
  if (cid === null) return [];

  const authClient = GESI.getClient(charName);
  const service = ESI.forEndpoint(authClient, 'corporations_corporation_contracts_contract_items');
  const result = service.get({ contract_id: cid });

  return result.error ? [] : result.data;
}

function _pickCharForContract(candidates, contractRow, idMap) {
  // candidates: array of { ch, c } for the same contract_id
  // contractRow: any one of those (for acceptor_id, etc.)
  // idMap: { name -> character_id } from CharIDMap()
  if (!candidates || !candidates.length) return '';

  var acc = String(contractRow.acceptor_id || '').trim();
  if (acc && idMap) {
    for (var i = 0; i < candidates.length; i++) {
      var ch = candidates[i].ch || '';
      if (ch && idMap[ch] && String(idMap[ch]) === acc) return ch;
    }
  }
  // fallback: first seen
  return candidates[0].ch || '';
}


// ==========================================================================================
// START LEDGER FUNCTIONS
// ==========================================================================================

/**
 * --- Raw_loot -> Material_Ledger (UUID Delta Mode) ---
 * Generates unique Transaction IDs for every delta.
 * CRITICAL FIX: Only saves the snapshot if the ledger write succeeds.
 */
function _runLootDeltaImport(ss, lootData, asOfDate, sourceLabel, writeNegatives) {
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  const dateStr = asOfDate ? _isoDate(asOfDate) : _isoDate(Date.now());
  const source = sourceLabel || 'LOOT';
  const allowNeg = !!writeNegatives;
  const charName = getCorpAuthChar(ss);
  const log = LoggerEx.withTag('LOOT_DELTA');

  if (!lootData || lootData.rows.length === 0) {
    log.log('loot_import', { status: 'Skipped: No fresh external loot data available.' });
    return 0;
  }
  const loot = lootData;
  const MaterialLedger = ML.forSheet(LEDGER_BUY_SHEET);

  const h = loot.h;
  const cTid = h['type_id'], cQty = h['total_quantity'], cBuy = h['weighted_average_buy'], cVal = h['weighted_average_value'];

  if ([cTid, cQty, cBuy, cVal].some(v => v == null)) {
    throw new Error(`'${RAW_LOOT_SHEET}' must have headers: type_id, total_quantity, weighted_average_buy, weighted_average_value`);
  }

  // 1. Calculate Deltas
  const curr = new Map();
  for (const r of loot.rows) {
    const tid = Number(r[cTid]) || 0;
    if (!tid) continue;
    const qty = Number(String(r[cQty]).replace(/[^\d.\-]/g, '')) || 0;
    const sBuy = String(r[cBuy] == null ? '' : r[cBuy]).replace(/[^\d.\-]/g, '').replace(/,/g, '');
    const buy = isFinite(Number(sBuy)) ? Number(sBuy) : 0;
    const sVal = String(r[cVal] == null ? '' : r[cVal]).replace(/[^\d.\-]/g, '').replace(/,/g, '');
    const val = isFinite(Number(sVal)) ? Number(sVal) : 0;
    curr.set(tid, { qty, val, buy });
  }

  const props = PropertiesService.getDocumentProperties();
  const prevRaw = props.getProperty(SNAP_KEY);
  const prev = prevRaw ? JSON.parse(prevRaw) : {};

  const allTids = new Set([...curr.keys(), ...Object.keys(prev).map(x => Number(x) || 0)]);
  const outRows = [];

  for (const tid of allTids) {
    const cur = curr.get(tid) || { qty: 0, val: 0, buy: 0 };
    const p = prev[String(tid)] || { qty: 0, val: 0 };
    const dq = cur.qty - (Number(p.qty) || 0);

    if (dq === 0) continue;
    if (!allowNeg && dq < 0) continue;

    let unit = (isFinite(cur.val) && cur.qty > 0) ? (cur.val / cur.qty) : (cur.buy || 0);
    if (!(unit > 0)) unit = cur.buy || 0;

    // GENERATE UUID for every delta event
    outRows.push({
      date: dateStr,
      type_id: tid,
      qty: dq,
      unit_value_filled: unit,
      source: source,
      char: charName,
      contract_id: Utilities.getUuid() // Unique Transaction ID
    });
  }

  if (outRows.length === 0) {
    log.log('loot_import', { status: 'Skipped ledger update: No deltas found.', processed: allTids.size, date: dateStr });
    return 0;
  }

  // 2. Write to Ledger (Using UUID key = Append)
  // FIX: Check the result object to ensure success BEFORE saving snapshot.
  const LOOT_KEYS = ['date', 'source', 'type_id', 'contract_id']
  const result = MaterialLedger.upsert(LEDGER_KEYS, outRows);
  const count = result.rows || 0;

  // 3. Safe Snapshot Save
  if (result.status === "SUCCESS" || count > 0) {
    const nextSnap = {};
    for (const [tid, cur] of curr.entries()) {
      nextSnap[String(tid)] = { qty: cur.qty, val: cur.val };
    }
    props.setProperty(SNAP_KEY, JSON.stringify(nextSnap));

    log.log('loot_import', { appended: count, status: "SUCCESS", date: dateStr });
  } else {
    log.warn('loot_import', { status: "WRITE_FAILED_SNAPSHOT_NOT_SAVED", error: result.errorMerssage });
  }

  return count;
}

/**
 * PERMANENT SHARDING (PropertiesService)
 * Mirror of Utility logic but for permanent storage.
 * Uses 8000 byte chunks to stay safely under the 9KB individual property limit.
 */
function _chunkAndPut_Permanent(key, content) {
  const props = PropertiesService.getScriptProperties();
  const MAX_SIZE = 8000;

  const chunks = [];
  let offset = 0;
  while (offset < content.length) {
    chunks.push(content.substr(offset, MAX_SIZE));
    offset += MAX_SIZE;
  }

  const payload = {};
  chunks.forEach((c, i) => { payload[key + "_" + i] = c; });
  payload[key + "_chunks"] = chunks.length.toString();

  props.setProperties(payload);
  return true;
}

function _getAndDechunk_Permanent(key) {
  const props = PropertiesService.getScriptProperties();
  const countStr = props.getProperty(key + "_chunks");

  if (!countStr) return props.getProperty(key);

  const count = parseInt(countStr, 10);
  let full = "";
  for (let i = 0; i < count; i++) {
    const part = props.getProperty(key + "_" + i);
    if (!part) return null;
    full += part;
  }
  return full;
}

function emergencyPropertyCleanup() {
  const props = PropertiesService.getScriptProperties();
  const allKeys = props.getKeys();
  // Find all shards related to the ledger buffer
  const shards = allKeys.filter(k => k.startsWith('LEDGER_PENDING_BUFFER'));
  shards.forEach(k => props.deleteProperty(k));
  console.log(`✅ Cleanup Complete. Deleted ${shards.length} property shards. Quota restored.`);
}

/**
 * NEW: Helper function to run all loot delta processing steps
 * Assumes lock is held by caller.
 */
function runLootDeltaPhase(ss) {
  const log = LoggerEx.withTag('MASTER_SYNC');
  let lootData = null;

  try {
    log.info('Running _fetchProcessedLootData (External Data Sync)...');
    lootData = _fetchProcessedLootData();
  } catch (e) {
    log.error('_fetchProcessedLootData FAILED', e.message);
    return false; // Tells the orchestrator to retry on next tick
  }

  try {
    if (lootData) {
      log.info('Executing loot delta calculation and import...');
      // Assumes _runLootDeltaImport no longer uses internal withSheetLock
      _runLootDeltaImport(ss, lootData, null, null, false);

      log.info('Loot Delta Phase completed successfully.');
      return true; // Tells the orchestrator to start the 60m cooldown
    } else {
      log.warn('Skipping loot delta import: Loot data could not be fetched/processed.');
      return false; // Data missing/invalid, trigger a retry
    }
  } catch (e) {
    log.error('Loot Delta Phase FAILED', e.message);
    return false; // Tells the orchestrator to retry on next tick
  }
}

function resetContractSync() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) {
    Logger.log("Reset failed: Script Lock busy. Try again.");
    return;
  }

  try {
    const SCRIPT_PROP = PropertiesService.getScriptProperties();

    // 1. Clear Anchors, Leases, and State Flags
    SCRIPT_PROP.deleteProperty('lastProcessedContractId');
    SCRIPT_PROP.deleteProperty('contractJobLeaseUntil');
    SCRIPT_PROP.deleteProperty('cogsJobStep');
    SCRIPT_PROP.deleteProperty('PROCESSED_CONTRACT_IDS');

    // 2. Clear All ESI Contract Cache Expirations so it forces a live fetch
    SCRIPT_PROP.getKeys().forEach(k => {
      if (k.startsWith('EXP_CONTRACTS_')) {
        SCRIPT_PROP.deleteProperty(k);
      }
    });

    // 3. Clear RAW Sheets
    const sheetsToClear = ['Contracts (RAW)', 'Contract Items (RAW)'];
    sheetsToClear.forEach(name => {
      const sh = ss.getSheetByName(name);
      if (sh) {
        const lastRow = sh.getLastRow();
        if (lastRow > 1) {
          sh.getRange(2, 1, lastRow - 1, sh.getLastColumn()).clearContent();
          Logger.log("Cleared data in " + name);
        }
      }
    });

    Logger.log("Contract Sync Reset Complete.");
    if (typeof SpreadsheetApp !== 'undefined') {
      SpreadsheetApp.getUi().alert("Contract Sync Reset. ESI caches cleared and anchor reset.");
    }

  } catch (e) {
    Logger.log("Error resetting contract sync: " + e.message);
  } finally {
    lock.releaseLock();
  }
}



function getEndpointForContract(availability) {
  // If the contract is public, we use the specific endpoint 
  // that you've confirmed provides the BP data.
  return (availability === 'public')
    ? 'contracts_public_items_contract_id'
    : 'corporations_corporation_contracts_contract_items';
}

/**
 * Purges Ledgered and Toxic contracts from RAW sheets.
 * Re-architected to scan Parents first, ensuring empty/deleted contracts are caught.
 */
function purgeContractsWithLedgeredStatus(ss) {
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  const log = LoggerEx.withTag('PURGE_CONTRACTS');

  const itemsSheet = ss.getSheetByName('Contract Items (RAW)');
  const contractsSheet = ss.getSheetByName('Contracts (RAW)');

  if (!itemsSheet || !contractsSheet) {
    log.error("Could not find required sheets (Items/Contracts RAW).");
    return;
  }

  const processedCids = new Set();
  const toxicStatuses = ['deleted', 'expired', 'cancelled', 'rejected', 'failed'];

  // --- 1. SCAN CONTRACTS (RAW) AS THE SOURCE OF TRUTH ---
  const lastRow = contractsSheet.getLastRow();
  const lastCol = 16; // Adjust to the actual number of columns you have
  const contData = contractsSheet.getRange(1, 1, lastRow, lastCol).getValues();
  if (contData.length > 1) {
    const hCont = contData[0].map(h => String(h).trim().toLowerCase());
    const cCidIdx = hCont.indexOf('contract_id');
    const cSyncStatIdx = hCont.indexOf('sync_status');
    const cStatIdx = hCont.indexOf('status'); // The ESI Status

    if (cCidIdx === -1 || cSyncStatIdx === -1 || cStatIdx === -1) {
      log.error("Critical Failure: Missing 'contract_id', 'sync_status', or 'status' in Contracts (RAW).");
      return;
    }

    const contractsToKeep = [contData[0]]; // Keep Headers

    for (let i = 1; i < contData.length; i++) {
      const cid = String(contData[i][cCidIdx]).trim();
      const syncStatus = String(contData[i][cSyncStatIdx]).toUpperCase();
      const eveStatus = String(contData[i][cStatIdx]).toLowerCase();

      // THE HIT CRITERIA: Successfully Ledgered OR an ESI Trash Status
      if (syncStatus === 'LEDGERED' || toxicStatuses.includes(eveStatus)) {
        processedCids.add(cid);
      } else {
        contractsToKeep.push(contData[i]);
      }
    }

    // --- ATOMIC WRITE FOR CONTRACTS ---
    if (contData.length !== contractsToKeep.length) {
      contractsSheet.getRange(1, 1, contractsToKeep.length, contData[0].length).setValues(contractsToKeep);

      // THE BLOAT FIX (Parent Sheet)
      const diff = contData.length - contractsToKeep.length;
      if (diff > 0) {
        contractsSheet.deleteRows(contractsToKeep.length + 1, diff);
      }

      log.info(`Purged ${processedCids.size} parent contracts (Ledgered + Toxic).`);
    } else {
      log.info("No parent contracts required purging.");
    }
  }

  // --- 2. CLEAN UP CONTRACT ITEMS (RAW) ---
  // Only bother scanning items if we actually found parents to delete
  if (processedCids.size > 0) {
    const lastRowItems = itemsSheet.getLastRow();
    const lastColItems = 16; // Adjust to the actual number of columns you have
    const itemsData = itemsSheet.getRange(1, 1, lastRowItems, lastColItems).getValues();
    if (itemsData.length <= 1) return; // Nothing to clean

    const hItems = itemsData[0].map(h => String(h).trim().toLowerCase());
    const cidIdxItems = hItems.indexOf('contract_id');
    const statIdxItems = hItems.indexOf('sync_status'); // Fallback check

    if (cidIdxItems === -1) {
      log.error("Critical Failure: 'contract_id' missing in Items sheet.");
      return;
    }

    const itemsToKeep = [itemsData[0]]; // Keep Headers
    let purgedItemsCount = 0;

    for (let i = 1; i < itemsData.length; i++) {
      const cid = String(itemsData[i][cidIdxItems]).trim();
      const itemSyncStatus = statIdxItems !== -1 ? String(itemsData[i][statIdxItems]).toUpperCase() : '';

      // Destroy if the parent was destroyed, OR if it's somehow marked LEDGERED directly
      if (processedCids.has(cid) || itemSyncStatus === 'LEDGERED') {
        purgedItemsCount++;
      } else {
        itemsToKeep.push(itemsData[i]);
      }
    }

    // --- ATOMIC WRITE FOR ITEMS ---
    if (itemsData.length !== itemsToKeep.length) {
      itemsSheet.getRange(1, 1, itemsToKeep.length, itemsData[0].length).setValues(itemsToKeep);

      // THE BLOAT FIX (Child Sheet)
      const diff = itemsData.length - itemsToKeep.length;
      if (diff > 0) {
        itemsSheet.deleteRows(itemsToKeep.length + 1, diff);
      }

      log.info(`Purged ${purgedItemsCount} child items linked to removed contracts.`);
    }
  }
}

function clearContractCache() {
  const props = PropertiesService.getScriptProperties();
  const keys = props.getKeys();
  keys.forEach(k => {
    if (k.startsWith('EXP_CONTRACTS_')) {
      props.deleteProperty(k);
    }
  });
  console.log("Contract ESI caches cleared.");
}

function syncContracts(ss, charIdMap, forceRefresh = false, holdAnesthesia = false) {
  const log = LoggerEx.withTag('GESI_CONTRACTS');
  const SCRIPT_PROP = PropertiesService.getScriptProperties();

  if (ESI.isLocked()) {
    log.error("Aborting Sync: Global ESI Quota Locked.");
    return { contracts: 0 };
  }

  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  const authToon = getCorpAuthChar(ss);

  const corpClient = GESI.getClient(authToon);
  const corpService = ESI.forEndpoint(corpClient, EP_LIST_CORP);

  // --- THE FIX: Load the chunked State Tracker instead of LAST_CID ---
  const contractStatesStr = typeof _getAndDechunk_Permanent === 'function' 
    ? (_getAndDechunk_Permanent('CONTRACT_STATES') || '{}') 
    : '{}';
  let contractStates = {};
  try { contractStates = JSON.parse(contractStatesStr); } catch(e) {}

  const n = (v) => Number(v) || 0;
  const s = (v) => String(v || '');
  const NOW_MS = Date.now();

  const hdrC = ["char", "contract_id", "type", "sync_status", "issuer_id", "acceptor_id", "date_issued", "date_expired", "price", "reward", "collateral", "volume", "title", "availability", "start_location_id", "end_location_id"];
  const hdrI = ["char", "contract_id", "type_id", "quantity", "is_included", "is_singleton", "runs", "me", "te"];

  if (!charIdMap) charIdMap = _charIdMap(ss);
  const allNames = getCharNamesFast();
  const idNameMap = {};
  Object.entries(charIdMap).forEach(([name, id]) => { idNameMap[String(id)] = name; });

  let allTuples = [];
  log.info(`Syncing contract lists for ${allNames.length} characters + Corp...`);

  // --- PASS 1: DISCOVERY (PERSONAL CONTRACTS) ---
  allNames.forEach(charName => {
    const expKey = `EXP_CONTRACTS_CHAR_${charName}`;
    const storedExp = Number(SCRIPT_PROP.getProperty(expKey) || 0);

    if (!forceRefresh && NOW_MS < storedExp) {
      log.info(`[SKIP] ${charName}: Within ESI cache window.`);
      return;
    }

    const localCharClient = GESI.getClient(charName);
    const charService = ESI.forEndpoint(localCharClient, EP_LIST_CHAR);
    const result = charService.get({});

    if (result.error) {
      if (result.error.includes("404")) {
        log.info(`[SKIP] No contracts for ${charName} - 404 expected.`);
      } else {
        log.error(`[ESI_ERROR] ${charName}: ${result.error}`);
      }
      return;
    }

    if (result.headers) {
      const expHeader = result.headers['Expires'] || result.headers['expires'];
      if (expHeader) {
        SCRIPT_PROP.setProperty(expKey, new Date(expHeader).getTime().toString());
      }
    }

    if (Array.isArray(result.data)) {
      const validContracts = result.data.filter(c => CONTRACT_STATUSES.includes(String(c.status).toLowerCase()));
      const cTuples = _normalizeCharContracts([validContracts], [charName], idNameMap);
      cTuples.forEach(t => t.isCorp = false);
      allTuples = allTuples.concat(cTuples);
    }
  });

  // --- PASS 2: DISCOVERY (CORP CONTRACTS) ---
  const corpExpKey = `EXP_CONTRACTS_CORP`;
  const corpStoredExp = Number(SCRIPT_PROP.getProperty(corpExpKey) || 0);

  if (!forceRefresh && NOW_MS < corpStoredExp) {
    log.info(`[SKIP] Corp Contracts: Within ESI cache window.`);
  } else {
    const corpResult = corpService.get({});

    if (corpResult.error) {
      if (!corpResult.error.includes("404")) log.error(`[ESI_ERROR] Corp failed: ${corpResult.error}`);
    } else {
      if (corpResult.headers) {
        const expHeader = corpResult.headers['Expires'] || corpResult.headers['expires'];
        if (expHeader) {
          SCRIPT_PROP.setProperty(corpExpKey, new Date(expHeader).getTime().toString());
        }
      }

      if (Array.isArray(corpResult.data)) {
        const validCorpContracts = corpResult.data.filter(c => CONTRACT_STATUSES.includes(String(c.status).toLowerCase()));
        const corpTuples = _normalizeCorpContracts(validCorpContracts, authToon);
        corpTuples.forEach(t => t.isCorp = true);
        allTuples = allTuples.concat(corpTuples);
      }
    }
  }

  // --- PASS 3: COMPILE ITEM REQUESTS (GLOBAL CID LOCK) ---
  const itemRequests = [];
  const validTuples = [];
  const toxicStatuses = ['deleted', 'expired', 'cancelled', 'rejected', 'failed'];
  const processedCids = new Set(); 

  for (const tuple of allTuples) {
    const cid = _toIntOrNull(tuple.c.contract_id);
    const status = String(tuple.c.status || '').toLowerCase();
    const assignedChar = _getAttributedChar(tuple, idNameMap);

    const cidStr = String(cid);
    const prevStatus = contractStates[cidStr];

    // THE FIX: Skip ONLY if the contract status hasn't changed since last run, or if it's toxic.
    if (!cid || processedCids.has(cid) || prevStatus === status || toxicStatuses.includes(status)) {
      continue;
    }

    const endpoint = tuple.isCorp ? EP_ITEMS_CORP : EP_ITEMS_CHAR;
    itemRequests.push({
      cid: cid,
      char: tuple.isCorp ? authToon : tuple.ch,
      endpoint: endpoint,
      attributedChar: assignedChar,
      acceptor_id: tuple.c.acceptor_id
    });

    validTuples.push(tuple);
    processedCids.add(cid); 
  }

  // --- PASS 4: ITEM FETCHING & STRICT STRING DATE FORMATTING ---
  const outC_Combined = [];
  const outI_Combined = [];

  validTuples.forEach(tuple => {
    const c = tuple.c;
    
    const rawDate = c.date_completed || c.dateCompleted || c.date_accepted || c.dateAccepted || c.date_issued || c.dateIssued;
    let formattedDate = "";
    if (rawDate) {
      const parsed = new Date(rawDate);
      if (!isNaN(parsed.getTime())) {
        formattedDate = parsed.toISOString().substring(0, 19).replace('T', ' ');
      }
    }
    
    outC_Combined.push([
      tuple.ch, n(c.contract_id), s(c.type), s(c.status), n(c.issuer_id), n(c.acceptor_id),
      formattedDate, _isoDate(c.date_expired || c.dateExpired), n(c.price), n(c.reward),
      n(c.collateral), n(c.volume), s(c.title), s(c.availability), n(c.start_location_id), n(c.end_location_id)
    ]);
  });

  itemRequests.forEach(req => {
    log.info(`[FETCHING] CID ${req.cid} via ${req.endpoint} for ${req.attributedChar}`);
    let specificClient = GESI.getClient(req.char);
    let itemService = ESI.forEndpoint(specificClient, req.endpoint);
    
    let res = itemService.get({ contract_id: req.cid, _cb: Date.now() + Math.random() });

    if ((!res.data || res.data.length <= 1) && req.acceptor_id) {
      const acceptorName = idNameMap[String(req.acceptor_id)];
      if (acceptorName && acceptorName !== req.char) {
        log.info(`[FALLBACK] Retrying CID ${req.cid} via Acceptor (${acceptorName}) for full item manifest.`);
        specificClient = GESI.getClient(acceptorName);
        itemService = ESI.forEndpoint(specificClient, req.endpoint);
        res = itemService.get({ contract_id: req.cid });
      }
    }

    if (res.error && res.error.includes("404")) {
      log.info(`[EMPTY] CID ${req.cid} returned 404. Skipping.`);
      return;
    }

    if (res.error) {
      log.warn(`[FETCH_FAIL] CID ${req.cid} failed: ${res.error}`);
    } else if (Array.isArray(res.data) && res.data.length > 0) {
      log.info(`[FETCH_SUCCESS] CID ${req.cid} retrieved ${res.data.length} items.`);
      normalizeItemRows(res.data).forEach(item => {
        outI_Combined.push([req.attributedChar, req.cid, n(item.type_id), n(item.quantity), item.is_included ? 'TRUE' : 'FALSE', item.is_singleton ? 'TRUE' : 'FALSE', n(item.runs), n(item.me), n(item.te)]);
      });
    } else {
      log.info(`[EMPTY] CID ${req.cid} returned no item data.`);
    }
  });

  // --- PASS 5: SHEET WRITES & STATE UPDATE ---
  let needsWakeUp = false;
  try {
    if (!holdAnesthesia && typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

    if (outC_Combined.length > 0) {
      _appendData_(getOrCreateSheet(ss, CONTRACTS_RAW_SHEET, hdrC), hdrC, outC_Combined);
    }
    if (outI_Combined.length > 0) {
      _appendData_(getOrCreateSheet(ss, CONTRACT_ITEMS_RAW_SHEET, hdrI), hdrI, outI_Combined);
    }
    
    // SAVE STATES: Update dictionary with newly verified statuses
    validTuples.forEach(t => {
      if (t.c.contract_id) contractStates[String(t.c.contract_id)] = String(t.c.status).toLowerCase();
    });
    
    // Keep only the 1500 newest active contracts to prevent property bloat
    if (typeof _chunkAndPut_Permanent === 'function') {
        const stateKeys = Object.keys(contractStates).sort((a,b) => Number(b) - Number(a));
        const trimmedStates = {};
        stateKeys.slice(0, 1500).forEach(k => trimmedStates[k] = contractStates[k]);
        _chunkAndPut_Permanent('CONTRACT_STATES', JSON.stringify(trimmedStates));
    }
    
    // Purge the old, broken anchor
    SCRIPT_PROP.deleteProperty(PROP_KEY_LAST_CONTRACT_ID);

  } catch (e) {
    log.error('Failed to append raw contract data:', e.message);
  } finally {
    if (!holdAnesthesia && needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
  }

  return { contracts: outC_Combined.length, buyData: { contracts: outC_Combined, items: outI_Combined }, saleData: { contracts: [], items: [] } };
}

function _isoDate(d) {
  if (!d) return ""; // Leave blank if ESI didn't provide a date
  const validDate = new Date(d);
  return !isNaN(validDate.getTime()) ? validDate : "";
}

function _getAttributedChar(tuple, idNameMap) {
  // Try to resolve the actual participant using the Corp Roster ID Map
  if (idNameMap) {
      let accId = String(tuple.c.acceptor_id || '');
      let issId = String(tuple.c.issuer_id || '');
      
      // Prioritize the Acceptor, fallback to the Issuer
      if (accId && idNameMap[accId]) return idNameMap[accId];
      if (issId && idNameMap[issId]) return idNameMap[issId];
  }
  
  // Ultimate Fallback
  return tuple.ch;
}

function clearRawSheets(ss) {
  const log = LoggerEx.withTag('PURGE_CONTRACTS');
  const sheets = ['Contract Items (RAW)', 'Contracts (RAW)'];

  sheets.forEach(sheetName => {
    const sheet = ss.getSheetByName(sheetName);
    if (sheet) {
      // Clear data but keep headers (Row 1)
      const lastRow = sheet.getLastRow();
      if (lastRow > 1) {
        sheet.getRange(2, 1, lastRow - 1, 16).clearContent();
        log.info(`Wiped ${sheetName} successfully.`);
      }
    }
  });
}





// ==========================================================================================
// UNIVERSAL CONTRACT ROUTER (DRY)
// ==========================================================================================

function _routeContractsToLedger(ss, charIdMap, dataObj, isSale, holdAnesthesia) {
  const log = LoggerEx.withTag('GESI');
  const actionTag = isSale ? 'sales_ledger' : 'material_ledger';

  if (!dataObj || !dataObj.contracts || dataObj.contracts.length === 0 || !dataObj.items || dataObj.items.length === 0) {
    log.log(`contracts->${actionTag}`, { status: 'Skipped: In-memory data is empty.' });
    return 0;
  }

  ss = ss || SpreadsheetApp.getActiveSpreadsheet();

  // 1. DYNAMIC CONFIGURATION
  const targetSheetName = isSale ? LEDGER_SALE_SHEET : LEDGER_BUY_SHEET;
  const targetSourceTag = isSale ? "SALE" : "CONTRACT";
  const qtyMultiplier = isSale ? -1 : 1;

  const LedgerAPI = ML.forSheet(targetSheetName, ss);

  const hC_Names = ["char", "contract_id", "type", "status", "issuer_id", "acceptor_id", "date_issued", "date_expired", "price", "reward"];
  const hI_Names = ["char", "contract_id", "type_id", "quantity", "is_included"];

  const ix = (arr, name) => arr.indexOf(name);

  const colC = {
    char: ix(hC_Names, "char"),
    contract_id: ix(hC_Names, "contract_id"),
    date_issued: ix(hC_Names, "date_issued"),
    price: ix(hC_Names, "price"),
    reward: ix(hC_Names, "reward"),
    status: ix(hC_Names, "status")
  };

  const colI = { contract_id: ix(hI_Names, "contract_id"), type_id: ix(hI_Names, "type_id"), quantity: ix(hI_Names, "quantity"), is_included: ix(hI_Names, "is_included") };

  const LOGGED_IN_CHARS = new Set(getCharNamesFast());
  const cids = new Set(dataObj.contracts.map(c => c[colC.contract_id]));

  const itemsByCid = {};

  // PRE-STACKING PASS
  for (const rowI of dataObj.items) {
    const cid = rowI[colI.contract_id];
    if (!cids.has(cid)) continue;

    if (!itemsByCid[cid]) itemsByCid[cid] = new Map();

    const tid = rowI[colI.type_id];
    const qty = Number(rowI[colI.quantity] || 0);
    const is_included = String(rowI[colI.is_included]).toUpperCase() === 'TRUE';

    const contractItems = itemsByCid[cid];
    if (contractItems.has(tid)) {
      contractItems.get(tid).qty += qty;
    } else {
      contractItems.set(tid, {
        type_id: tid,
        qty: qty,
        is_included: is_included
      });
    }
  }

  const outRows = [];

  for (const rowC of dataObj.contracts) {
    const contractChar = String(rowC[colC.char] || "");
    const cid = String(rowC[colC.contract_id]);

    const rawPrice = Number(rowC[colC.price]) || 0;
    const rawReward = Number(rowC[colC.reward]) || 0;

    // --- STRICT ZERO-VALUE FILTER: BYPASS ZERO-PRICE & ZERO-REWARD TRANSFERS ---
    if (rawPrice === 0 && rawReward === 0) {
      console.log(`[SKIPPED_ZERO_VALUE] Contract ${cid} has 0 price and 0 reward. Bypassing.`);
      continue;
    }
    // --------------------------------------------------------------------------

    const status = String(rowC[colC.status] || "").toLowerCase();
    const toxicStatuses = ['deleted', 'expired', 'cancelled', 'rejected', 'failed'];
    if (toxicStatuses.includes(status)) {
      console.warn(`[REJECTED] Contract ${cid} (Status: ${status}) blocked from Ledger.`);
      continue;
    }

    if (!LOGGED_IN_CHARS.has(contractChar)) {
      console.warn(`[REJECTED] Contract ${cid}: Char '${contractChar}' not in active auth list.`);
      continue;
    }

    if (!itemsByCid[cid]) {
      console.warn(`[REJECTED] Contract ${cid}: No items found in itemsByCid map.`);
      continue;
    }

    const items = Array.from(itemsByCid[cid].values());
    
    const rawRouterDate = rowC[colC.date_issued];
    let issued = "";
    if (rawRouterDate) {
      const parsed = new Date(rawRouterDate);
      if (!isNaN(parsed.getTime())) {
        issued = parsed.toISOString().substring(0, 19).replace('T', ' ');
      }
    }

    for (const it of items) {
      if (!it.is_included) continue;
      if (it.qty <= 0) continue;

      let base_unit_cost = (items.length > 0 && it.qty > 0) ? (rawPrice / items.length) / it.qty : 0;

      outRows.push({
        date: issued,
        type_id: Number(it.type_id),
        qty: Number(it.qty) * qtyMultiplier,
        unit_value_filled: base_unit_cost,
        source: targetSourceTag,
        contract_id: cid,
        char: contractChar
      });
    }
  }

  if (outRows.length === 0) return 0;

  let needsWakeUp = false;
  if (!holdAnesthesia && typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

  try {
    const upsertResult = LedgerAPI.upsert(LEDGER_KEYS, outRows, true);
    const count = upsertResult.rows !== undefined ? upsertResult.rows : upsertResult;

    log.log(`contracts->${actionTag}`, { appended_or_updated: count, processed_rows: outRows.length });
    return count;
  } catch (e) {
    log.error(`_routeContractsToLedger (${actionTag}) WRITE FAILED`, e.message);
    throw e;
  } finally {
    if (!holdAnesthesia && needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
  }
}

// ==========================================================================================
// CONTRACT UNIT COST ALLOCATION HELPERS
// ==========================================================================================

/**
 * Helper to build the reference price map (Tier 1 & 2 prices).
 * Reads the 'market price Tracker' sheet. (Resolves missing dependency)
 */
function _buildRefPriceMap_(ss) {
  const log = LoggerEx.withTag('CONTRACT_ALLOC');
  const TRACKER_SHEET_NAME = 'market price Tracker';
  const HEADERS = ['type_id_filtered', 'Median Buy', 'Median Sell'];

  // Assumes _getData_ is robust (returns {rows, h})
  const dataObj = _getData_(ss, TRACKER_SHEET_NAME);
  if (dataObj.rows.length === 0) {
    log.warn(`[RefPrice] Tracker sheet is empty. Cannot allocate costs.`);
    return new Map();
  }

  const h = dataObj.h;
  const refMap = new Map();

  const cTid = h[HEADERS[0]];
  const cBuy = h[HEADERS[1]];
  const cSell = h[HEADERS[2]];

  dataObj.rows.forEach(row => {
    const type_id = Number(row[cTid]);
    const medianBuyStr = String(row[cBuy]).replace(/[^0-9.]/g, '');
    const medianSellStr = String(row[cSell]).replace(/[^0-9.]/g, '');

    const buy = parseFloat(medianBuyStr) || 0;
    const sell = parseFloat(medianSellStr) || 0;

    if (type_id > 0 && (buy > 0 || sell > 0)) {
      refMap.set(type_id, { buy, sell });
    }
  });

  log.info(`[RefPrice] Built price map for ${refMap.size} items.`);
  return refMap;
}

/**
 * Reads the user's primary market configuration from the spreadsheet cells.
 * Uses 'Location List'!C3 for Location ID and 'Market Overview'!C8 for Location Type.
 */
function _getPrimaryMarketConfig(ss) {
  const log = LoggerEx.withTag('MARKET_CONFIG');
  let locationId = 0;
  let locationType = 'Region'; // Default safe assumption

  try {
    // 1. Location ID from 'Location List'!C3 
    const locSheet = ss.getSheetByName('Location List');
    if (locSheet) {
      locationId = Number(locSheet.getRange('C3').getValue());
    }

    // 2. Location Type from 'Market Overview'!C8 
    const marketSheet = ss.getSheetByName('Market Overview');
    if (marketSheet) {
      locationType = String(marketSheet.getRange('C8').getValue()).trim() || locationType;
    }

    if (!locationId || isNaN(locationId)) {
      // Fallback to Amarr Region ID if user's ID is missing (better than Jita)
      locationId = 10000043;
      log.warn(`Location ID from 'Location List'!C3 was invalid. Defaulting to ${locationId}.`);
    }

  } catch (e) {
    log.error(`Error reading market config: ${e.message}`);
  }

  return { locationId, locationType };
}



/**
 * Robustly cleans and converts a price string to a positive number.
 */
function _cleanPrice_(value) {
  if (value == null || value === 0 || value === '') return 0;
  // Aggressively strip all non-digit, non-decimal characters (e.g., commas, ISK).
  const cleaned = String(value).replace(/[^\d.]/g, '');
  const num = Number(cleaned);
  return (Number.isFinite(num) && num > 0) ? num : 0;
}

/**
 * Helper to fetch prices for items missing from the initial _buildRefPriceMap_
 * Checks Tier 2 (Tracker) and Tier 3 (Fuzzwork API, using dynamic location).
 *
 * NOTE: Assumes _getPrimaryMarketConfig is available and functional.
 */
function _getContractPriceFallbackMap(ss, missingTids) {
  const log = LoggerEx.withTag('CONTRACT_FALLBACK');
  const fallbackMap = new Map();

  if (missingTids.length === 0) return fallbackMap;

  // --- Tier 2: Read Local Market Tracker for Missing Items ---
  const TRACKER_SHEET_NAME = "market price Tracker";
  const ID_HEADER = 'type_id_filtered';
  const BUY_HEADER = 'Median Buy';
  const requiredTids = new Set(missingTids);
  const tidsForFuzzwork = [];

  try {
    // Read data for Tier 2 check (local tracker)
    const allData = _getData_(ss, TRACKER_SHEET_NAME);
    const h = allData.h;
    const cTid = h[ID_HEADER];
    const cBuy = h[BUY_HEADER];

    if (cTid != null && cBuy != null) {
      for (const row of allData.rows) {
        const type_id = Number(row[cTid]);

        if (requiredTids.has(type_id)) {
          // Normalize price string
          const priceStr = String(row[cBuy]).replace(/ISK/gi, '').replace(/,/g, '').trim();
          const buyPrice = Number(priceStr);

          if (type_id > 0 && buyPrice > 0) {
            fallbackMap.set(type_id, { buy: buyPrice, sell: 0 });
            requiredTids.delete(type_id); // Item resolved locally
          }
        }
      }
    }

    // --- Tier 3: Prepare the remaining TIDs for API Call ---
    requiredTids.forEach(tid => tidsForFuzzwork.push(tid));

    if (tidsForFuzzwork.length > 0) {
      log.info(`Attempting Tier 3 Fuzzwork fallback for ${tidsForFuzzwork.length} missing items.`);

      // Get the dynamically configured market location
      const { locationId, locationType } = _getPrimaryMarketConfig(ss);

      // FIX: ONE-STEP CALL using fuzAPI.requestItems
      // Assumes this returns an array of item objects directly.
      const rawFuzResults = fuzAPI.requestItems(locationId, locationType, tidsForFuzzwork);

      // Process the resulting array of item objects directly.
      if (Array.isArray(rawFuzResults)) {
        rawFuzResults.forEach(item => {
          const tid = item.type_id;
          // Use item.buy.max to get the highest buy order (best acquisition cost)
          const maxBuyPrice = item.buy?.max || 0;

          if (tid > 0 && maxBuyPrice > 0) {
            fallbackMap.set(tid, { buy: maxBuyPrice, sell: 0 });
            log.debug(`Resolved Tier 3 cost for ${tid}: ${maxBuyPrice}`);
          }
        });
      }
    }

  } catch (e) {
    log.error(`Contract Price Fallback FAILED: ${e.message}`);
  }

  return fallbackMap;
}

/**
 * NEW: Wraps _getContractPriceFallbackMap to cache expensive Tier 3 prices.
 */
function _getContractPricesCached(ss, missingTids) {
  const log = LoggerEx.withTag('CONTRACT_CACHE');
  const cache = CacheService.getScriptCache();
  const cacheKey = 'CONTRACT_FALLBACK_PRICES_V1'; // Static key for all items
  const CACHE_TTL = 3600; // Cache these fallback prices for 1 hour

  // 1. Check for cached fallback map
  const cachedJson = cache.get(cacheKey);
  let cachedFallbackMap = new Map();

  if (cachedJson) {
    // Rebuild the Map from the cached JSON array
    const parsedArray = JSON.parse(cachedJson);
    cachedFallbackMap = new Map(parsedArray);
    log.info(`[CONTRACT_CACHE] Loaded ${cachedFallbackMap.size} fallback prices from cache.`);
  }

  // 2. Identify TIDs *still* missing after checking local and cache
  const finalMissingTids = missingTids.filter(tid => !cachedFallbackMap.has(tid));

  if (finalMissingTids.length > 0) {
    log.info(`[CONTRACT_CACHE] Running API for ${finalMissingTids.length} uncached items.`);

    // 3. Run the slow, API-dependent function only for items still missing
    const newFallbackMap = _getContractPriceFallbackMap(ss, finalMissingTids);

    if (newFallbackMap.size > 0) {
      // 4. Merge new results with the cache
      newFallbackMap.forEach((v, k) => cachedFallbackMap.set(k, v));

      // 5. Store the entire merged map back into the cache
      const jsonToCache = JSON.stringify(Array.from(cachedFallbackMap.entries()));
      cache.put(cacheKey, jsonToCache, CACHE_TTL);
      log.info(`[CONTRACT_CACHE] Cached and merged ${newFallbackMap.size} new prices. Total cached: ${cachedFallbackMap.size}.`);
    }
  }

  // 6. Return the consolidated map for lookup
  return cachedFallbackMap;
}

/**
 * Helper to build a map of contract prices for allocation reference.
 * Reads the Contracts (RAW) sheet. (Resolves missing dependency)
 */
function _buildContractPriceMap_(ss) {
  const log = LoggerEx.withTag('CONTRACT_ALLOC');
  const RAW_SHEET = "Contracts (RAW)";
  const HEADERS = ['contract_id', 'price', 'collateral', 'reward', 'char', 'date_issued'];

  const dataObj = _getData_(ss, RAW_SHEET);
  if (dataObj.rows.length === 0) {
    log.warn(`[PriceMap] Contracts RAW sheet is empty. Skipping.`);
    return new Map();
  }

  const h = dataObj.h;
  const priceMap = new Map();

  const cContractId = h[HEADERS[0]];
  const cPrice = h[HEADERS[1]];
  const cCollateral = h[HEADERS[2]];
  const cReward = h[HEADERS[3]];
  const cChar = h[HEADERS[4]];
  const cDate = h[HEADERS[5]];

  dataObj.rows.forEach(row => {
    const contract_id = String(row[cContractId]);
    const price = Number(String(row[cPrice]).replace(/[^\d.]/g, '')) || 0;
    const collateral = Number(String(row[cCollateral]).replace(/[^\d.]/g, '')) || 0;
    const reward = Number(String(row[cReward]).replace(/[^\d.]/g, '')) || 0;
    const char = String(row[cChar]);

    if (contract_id) {
      priceMap.set(contract_id, { price, collateral, reward, char, date: String(row[cDate]) });
    } // <--- This closing bracket was missing
  });

  log.info(`[PriceMap] Built price map for ${priceMap.size} contracts.`);
  return priceMap;
}

// ==========================================================================================
// UNIT COST ALLOCATION FUNCTION
// ==========================================================================================


/**
 * Worker function that executes the expensive COGS allocation logic.
 * NOW CHECKS DEPENDENCIES: Loot, Journal, and Contracts must have run at least once.
 */
function _runRebuildContractUnitCostsWorker() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const funcName = '_runRebuildContractUnitCostsWorker';

  const workerFunc = () => {
    const log = LoggerEx.withTag('COGS_WORKER');

    // Check against the exact keys the Orchestrator writes
    const getTs = (jobName) => parseInt(SCRIPT_PROP.getProperty('LAST_RUN_' + jobName) || '0', 10);

    const lastLoot = getTs('runLootDeltaPhase');
    const lastJournal = getTs('TransactionsAndJournalSync');
    const lastContracts = getTs('runContractLedgerPhase');

    const now = Date.now();
    const MAX_AGE_MS = 24 * 60 * 60 * 1000; // 24 Hours in milliseconds

    const isStale = (ts) => ts === 0 || (now - ts > MAX_AGE_MS);

    // Strict Freshness Dependency check
    if (isStale(lastLoot) || isStale(lastJournal) || isStale(lastContracts)) {
      log.warn('ABORTING COGS: Dependencies missing or too old (Stale Data).');
      log.info(`Debug: LootStale=${isStale(lastLoot)}, JournalStale=${isStale(lastJournal)}, ContractsStale=${isStale(lastContracts)}`);
      SCRIPT_PROP.deleteProperty('cogsJobStep');
      return;
    }

    if (SCRIPT_PROP.getProperty('cogsJobStep') !== 'FINALIZING') {
      log.warn('COGS worker called outside FINALIZING state. Aborting.');
      return;
    }

    // --- THE FIX: Build the price map before calling the allocator ---
    const priceMap = _buildContractPriceMap_(ss);
    rebuildContractUnitCosts(ss, null, priceMap, false);

    SCRIPT_PROP.deleteProperty('cogsJobStep');
    log.info('COGS Finalization complete.');
  };

  executeWithTryLock(workerFunc, funcName);
}


function rebuildContractUnitCosts(ss, items, priceMap, holdAnesthesia) {
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();
  const log = LoggerEx.withTag('CONTRACT_UNIT_COST');
  const LEDGER_BUY_SHEET = 'Material_Ledger';

  if (!priceMap) {
    priceMap = _buildContractPriceMap_(ss);
  }

  const allocMode = String(_getNamedOr_('setting_contract_alloc_mode', 'REF')).toUpperCase();
  const bpcMap = _buildInternalBpcMap_(ss);
  const refMap = _buildRefPriceMap_(ss);

  const itemsByCid = new Map();
  const allUniqueTids = new Set();

  // --- HYBRID DATA SOURCE ROUTER ---
  if (items && Array.isArray(items) && items.length > 0) {
    // PATH A: Use in-memory items passed directly from the active sync
    items.forEach(item => {
      // Handle both positional arrays from syncContracts and flat objects
      const cid = String(Array.isArray(item) ? item[1] : (item.contract_id || item.cid));
      const tid = Number(Array.isArray(item) ? item[2] : (item.type_id || item.tid));
      const qty = Number(Array.isArray(item) ? item[3] : (item.quantity || item.qty || 0));
      const isIncluded = Array.isArray(item) ? (String(item[4]).toUpperCase() === 'TRUE') : (item.is_included === true || String(item.is_included).toUpperCase() === 'TRUE');
      const isSingleton = Array.isArray(item) ? (String(item[5]).toUpperCase() === 'TRUE') : (item.is_singleton === true || String(item.is_singleton).toUpperCase() === 'TRUE');
      const runs = Number(Array.isArray(item) ? item[6] : (item.runs || 0));
      const me = Number(Array.isArray(item) ? item[7] : (item.me || 0));
      const te = Number(Array.isArray(item) ? item[8] : (item.te || 0));

      if (isIncluded && qty > 0 && cid && tid > 0) {
        if (!itemsByCid.has(cid)) itemsByCid.set(cid, new Map());
        const contractItems = itemsByCid.get(cid);

        if (contractItems.has(tid)) {
          contractItems.get(tid).qty += qty;
          if (isSingleton) contractItems.get(tid).is_singleton = true;
        } else {
          contractItems.set(tid, {
            tid,
            qty,
            runs: runs,
            me: me,
            te: te,
            is_singleton: isSingleton
          });
        }

        if (!refMap.has(tid) && !bpcMap.has(tid)) {
          allUniqueTids.add(tid);
        }
      }
    });
  } else {
    // PATH B: Fallback to reading the RAW sheet if no items were passed in memory (Background Worker)
    const ci = _getData_(ss, 'Contract Items (RAW)');
    if (!ci || ci.rows.length === 0) return 0;

    const { contract_id: hCid, type_id: hTid, quantity: hQty, is_included: hInc, is_singleton: hSing, runs: hRuns, me: hMe, te: hTe, sync_status: hStat } = ci.h;

    ci.rows.forEach(row => {
      if (hStat !== undefined && String(row[hStat]).toUpperCase() === 'LEDGERED') return;

      const qty = Number(row[hQty] || 0);
      if (String(row[hInc]).toUpperCase() === 'TRUE' && qty > 0) {
        const cid = String(row[hCid]);
        const tid = Number(row[hTid]);
        const isSingleton = String(row[hSing]).toUpperCase() === 'TRUE';

        if (!itemsByCid.has(cid)) itemsByCid.set(cid, new Map());
        const contractItems = itemsByCid.get(cid);

        if (contractItems.has(tid)) {
          contractItems.get(tid).qty += qty;
          if (isSingleton) contractItems.get(tid).is_singleton = true;
        } else {
          contractItems.set(tid, {
            tid,
            qty,
            runs: Number(row[hRuns] || 0),
            me: Number(row[hMe] || 0),
            te: Number(row[hTe] || 0),
            is_singleton: isSingleton
          });
        }

        if (!refMap.has(tid) && !bpcMap.has(tid)) {
          allUniqueTids.add(tid);
        }
      }
    });
  }

  if (itemsByCid.size === 0) {
    log.info("No items to process.");
    return 0;
  }

  const fallbackMap = _getContractPricesCached(ss, Array.from(allUniqueTids));
  const outRows = [];

 for (const [cid, itemMap] of itemsByCid.entries()) {
    const meta = priceMap.get(cid);
    if (!meta) continue;

    const itemsArr = Array.from(itemMap.values());
    const totalContractValue = meta.price + meta.collateral - meta.reward;

    // --- BYPASS ZERO-VALUE CONTRACTS IN UNIT COST REBUILDER ---
    if (totalContractValue <= 0) {
      log.info(`[SKIPPED_ZERO_VALUE] Contract ${cid} has zero total value. Bypassing cost rebuild.`);
      continue;
    }
    // -----------------------------------------------------------

    let totalReferenceValue = 0;
    let singletonTrashCount = 0;

    itemsArr.forEach(item => {
      const internalVal = bpcMap.get(item.tid);
      const priceObj = refMap.get(item.tid) || fallbackMap.get(item.tid);
      const baseMarketValue = internalVal || priceObj?.buy || 0;

      const isBlueprint = (item.runs > 0 || item.me > 0 || item.te > 0);

      // --- THE 5 MILLION ISK HEURISTIC ---
      item.isDamagedTrash = (item.is_singleton && !isBlueprint && baseMarketValue < 5000000);

      if (item.isDamagedTrash) {
        item.resolvedPrice = 0;
        singletonTrashCount += item.qty; // Account for stack size (1 ISK per unit)
      } else {
        item.resolvedPrice = baseMarketValue;
        totalReferenceValue += (item.resolvedPrice * item.qty);
      }
    });

    const adjustedContractValue = totalContractValue - singletonTrashCount;
    const pricePerRefUnit = (totalReferenceValue > 0) ? (adjustedContractValue / totalReferenceValue) : 0;
    const simpleVolumeSplit = (itemsArr.length > 0) ? (adjustedContractValue / itemsArr.length) : 0;

   itemsArr.forEach(item => {
      let unitCost = 0;

      if (item.isDamagedTrash) {
        unitCost = 1; // Assign nominal 1 ISK for the ledger
      } else if (totalContractValue <= 0) {
        // THE 0-ISK FIX: If it's a free internal transfer, inherit the current Blended Cost
        // This prevents massive 0-ISK transfers from crashing the weighted averages
        unitCost = item.resolvedPrice; 
      } else if (allocMode === 'REF' && totalReferenceValue > 0 && item.resolvedPrice > 0) {
        unitCost = item.resolvedPrice * pricePerRefUnit;
      } else {
        unitCost = simpleVolumeSplit / item.qty;
      }

      outRows.push({
        date: meta.date,
        source: "CONTRACT",
        char: meta.char,
        contract_id: cid,
        type_id: item.tid,
        qty: item.qty,
        unit_value_filled: unitCost,
        metadata: { runs: item.runs, me: item.me, te: item.te }
      });
    });
  }

  if (outRows.length === 0) return 0;

  let needsWakeUp = false;
  try {
    if (!holdAnesthesia && typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

    const MaterialLedger = ML.forSheet(LEDGER_BUY_SHEET);
   const result = MaterialLedger.upsert(LEDGER_KEYS, outRows, holdAnesthesia, true)

    const appendedCount = result.appended || 0;
    const upsertedCount = result.upserted || 0;
    log.info(`Upserted ${appendedCount + upsertedCount} rows to ${LEDGER_BUY_SHEET}.`);

    const processedIds = Array.from(itemsByCid.keys());
    _markContractsLedgered_(ss, processedIds);

    return result.totalRows || 0;

  } catch (e) {
    log.error('rebuildContractUnitCosts WRITE FAILED', e.message);
    throw e;
  } finally {
    if (!holdAnesthesia && needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
  }
}

/**
 * Utility function to batch-update the Status column to 'LEDGERED'
 * for specific contracts without causing Apps Script timeouts.
 */
function _markContractsLedgered_(ss, processedIds) {
  const log = LoggerEx.withTag('STAMP_SYNC');
  const idSet = new Set(processedIds.map(String));

  // --- 1. HANDLE CONTRACT ITEMS (RAW) ---
  const itemSh = ss.getSheetByName('Contract Items (RAW)');
  if (itemSh) {
    const data = itemSh.getDataRange().getValues();
    const h = data[0].map(h => String(h).trim()); // Preserve case
    const cidIdx = h.indexOf('contract_id');
    const statIdx = h.indexOf('sync_status'); // Capitalized only

    if (cidIdx !== -1 && statIdx !== -1) {
      for (let i = 1; i < data.length; i++) {
        if (idSet.has(String(data[i][cidIdx]))) {
          data[i][statIdx] = 'LEDGERED';
        }
      }
      itemSh.getDataRange().setValues(data);
      log.info(`Stamped Contract Items (RAW)`);
    }
  }

  // --- 2. HANDLE CONTRACTS (RAW) - THE COLLISION SHEET ---
  const contSh = ss.getSheetByName('Contracts (RAW)');
  if (contSh) {
    const data = contSh.getDataRange().getValues();
    const h = data[0].map(h => String(h).trim());
    const cidIdx = h.indexOf('contract_id');
    // FORCE: Look for Capitalized 'Status', skip lowercase 'status'
    const statIdx = h.lastIndexOf('sync_status');

    if (cidIdx !== -1 && statIdx !== -1) {
      for (let i = 1; i < data.length; i++) {
        if (idSet.has(String(data[i][cidIdx]))) {
          data[i][statIdx] = 'LEDGERED';
        }
      }
      contSh.getDataRange().setValues(data);
      log.info(`Stamped Contracts (RAW) using column index ${statIdx}`);
    } else {
      log.error(`STAMP FAILED: Could not find 'contract_id' or 'Status' in Contracts (RAW)`);
    }
  }
}

function runContractLedgerPhase(ss, startTime) {
  startTime = startTime || Date.now();
  const log = LoggerEx.withTag('MASTER_SYNC');
  ss = ss || SpreadsheetApp.getActiveSpreadsheet();

  // --- 1. START TRUE GLOBAL ANESTHESIA ---
  let needsWakeUp = false;
  if (typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

  try {
    const charIdMap = _charIdMap(ss);
    
    // Pass holdAnesthesia = true so syncContracts doesn't pulse
    const syncResult = syncContracts(ss, charIdMap, false, true);

    if (syncResult.contracts > 0) {
      log.info(`Sync found ${syncResult.contracts} NEW contracts.`);

     

      // 2. Route Data (All intermediate summaries are skipped)
      if (syncResult.buyData.contracts.length > 0) {
        _routeContractsToLedger(ss, charIdMap, syncResult.buyData, false, true);
      }
      if (syncResult.saleData.contracts.length > 0) {
        _routeContractsToLedger(ss, charIdMap, syncResult.saleData, true, true);
      }

      // 3. Finalize
      const priceMap = _buildContractPriceMap_(ss);
      rebuildContractUnitCosts(ss, syncResult.buyData.items, priceMap, true);

      clearRawSheets(ss);

      // 4. EXPLICIT UNIFIED SUMMARY UPDATE
      log.info("Triggering unified Blended Cost update...");
      ML.forSheet('Material_Ledger', ss).updateBlendedSummary();
      ML.forSheet('Sales_Ledger', ss).updateBlendedSummary();
    }
  } finally {
    // --- END TRUE GLOBAL ANESTHESIA ---
    if (needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
  }
}

function trigger_runContractLedgerPhase() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const log = (typeof LoggerEx !== 'undefined') ? LoggerEx.withTag('TRIGGER') : console;
  const SCRIPT_PROP = PropertiesService.getScriptProperties();
  const LEASE_KEY = 'runContractLedgerPhase_LEASE';
  const NOW_MS = Date.now();

  const activeLease = parseInt(SCRIPT_PROP.getProperty(LEASE_KEY) || '0', 10);
  if (activeLease > NOW_MS) {
    log.warn("Skipping trigger_runContractLedgerPhase: Active lease already exists.");
    return;
  }

  ss.toast("Attempting to secure lock...", "Contract Ledger", 3);

  const success = executeWithTryLock(() => {
    try {
      SCRIPT_PROP.setProperty(LEASE_KEY, (Date.now() + 240000).toString());

      ss.toast("Lock secured. Processing contracts...", "Contract Ledger", 5);
      log.info("Manual trigger: runContractLedgerPhase started.");

      runContractLedgerPhase(ss, NOW_MS);

      SCRIPT_PROP.setProperty('LAST_RUN_runContractLedgerPhase', NOW_MS.toString());

      log.info("Manual trigger: runContractLedgerPhase completed.");
      ss.toast("Contract ledger updated successfully.", "Contract Ledger", 5);
      return true;
    } catch (e) {
      log.error("Manual Contract Ledger failed: " + e.message);
      ss.toast("Contract pipeline encountered an error. Check logs.", "Contract Ledger", 8);
      return false;
    } finally {
      SCRIPT_PROP.deleteProperty(LEASE_KEY);
    }
  }, 'trigger_runContractLedgerPhase', 240000);

  if (success === false) {
    ss.toast("System is currently busy or in Maintenance mode. Try again in a moment.", "Pipeline Blocked", 8);
  }
}

function debugContractItems() {
  const authClient = GESI.getClient("Matrix Khamez"); // or Jason/Alec
  const service = ESI.forEndpoint(authClient, 'characters_character_contracts_contract_items');
  const res = service.get({ contract_id: 236225074 });
  console.log(JSON.stringify(res.data, null, 2));
}


function fixBackdatedContract() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sh = ss.getSheetByName('Material_Ledger');
  const data = sh.getDataRange().getValues();
  
  const h = data[0].map(h => String(h).trim().toLowerCase());
  const dateCol = h.indexOf('date');
  const cidCol = h.indexOf('contract_id');
  
  let updated = 0;
  // Get today's timestamp formatted for the ledger
  const today = new Date().toISOString().substring(0, 19).replace('T', ' '); 

  for (let i = 1; i < data.length; i++) {
    if (String(data[i][cidCol]) === '236024746') {
      data[i][dateCol] = today; // Overwrite 9/13/2026 with today
      updated++;
    }
  }
  
  sh.getDataRange().setValues(data);
  console.log(`Updated ${updated} items for Matrix to today's date.`);
}
function wipeCorruptedCorpContracts() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sh = ss.getSheetByName('Material_Ledger');
  const data = sh.getDataRange().getValues();
  
  const h = data[0].map(h => String(h).trim().toLowerCase());
  const cidCol = h.indexOf('contract_id');
  const charCol = h.indexOf('char');
  
  let deleted = 0;
  // Loop backwards to safely delete rows
  for (let i = data.length - 1; i > 0; i--) {
    if (data[i][charCol] === 'Jason Kilman' && 
       (String(data[i][cidCol]) === '236262227' || String(data[i][cidCol]) === '236225074')) {
      sh.deleteRow(i + 1);
      deleted++;
    }
  }
  
  console.log(`Wiped ${deleted} corrupted Jason Kilman rows.`);
  
  // Force the script to re-fetch them correctly
  resetContractSync(); 
}
