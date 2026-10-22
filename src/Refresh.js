/** ============================================================================
 * Refresh Script (Trigger Management)
 * ----------------------------------------------------------------------------
 * NOTE: This module contains legacy functions for manual menu use, 
 * primarily intended to trigger asynchronous spreadsheet recalculations 
 * and flag updates. All heavy data synchronization is now handled by 
 * the masterOrchestrator and triggerCacheWarmerWithRetry.
 * ========================================================================== */

/* global LoggerEx, SpreadsheetApp, Utilities, fuzzworkCacheRefresh, withLock_ */

// --- CONFIGURATION ---
// The cell used in the sheet formulas (e.g., =marketStatDataBoth(..., Utility!A1)).
const RECALC_CELL_SPEC = 'Utility!E3';
// ---------------------

function _L_info(tag, obj) {
  try {
    if (typeof LoggerEx !== 'undefined' && LoggerEx.log) LoggerEx.log(tag, obj);
    else console.log(tag, obj);
  } catch (_) { }
}


function debugFlagSheet() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sh = ss.getSheetByName(UTILITY_SHEET);
  
  if (!sh) {
    console.error("Sheet '" + UTILITY_SHEET + "' not found!");
    return;
  }
  
  const targetRange = sh.getRange(A1_ALL_RESET);
  console.log("Current values in " + A1_ALL_RESET + ":", targetRange.getValues());
  
  // Try writing 0 directly and flushing
  targetRange.setValues([[0, 0, 0]]);
  SpreadsheetApp.flush();
  
  console.log("Values after forced write of 0:", targetRange.getValues());
}



// --- LEGACY FLAG MANAGEMENT (Safe for Menu Use) ---

const REFRESH_DELAY_MS = 300;
const UTILITY_SHEET = "Utility";
const A1_ALL_RESET = "B3:D3";
const A1_DYNAMIC = "B3";
const A1_STATIC = "C3";
const A1_ESI = "D3";

/**
 * Helper to acquire document lock
 * FIX: Increased waitLock time to 30,000ms (30 seconds)
 */
function withLock_(fn) {
  const lock = LockService.getDocumentLock();
  if (!lock.tryLock(30000)) {
    throw new Error("Lock timeout: another process was holding the lock for too long.");
  }
  try {
    fn();
  } finally {
    lock.releaseLock();
  }
}

function sheet_() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sh = ss.getSheetByName(UTILITY_SHEET);
  if (!sh) throw new Error('Utility sheet missing: "' + UTILITY_SHEET + '"');
  return sh;
}

function resetFlags_() {
  const sh = sheet_();
  sh.getRange(A1_ALL_RESET).setValues([[0, 0, 0]]);
  SpreadsheetApp.flush();
}

function nudge_(a1) {
  const sh = sheet_();
  sh.getRange(a1).setValue(1);
}


function refreshData() {
  // 1. ScriptLock: Fast UI spam barrier (fails instantly if you double-click)
  const scriptLock = LockService.getScriptLock();
  if (!scriptLock.tryLock(2000)) {
    SpreadsheetApp.getActiveSpreadsheet().toast("Process already running.", "UI Locked", 3);
    return;
  }

  try {
    const sh = sheet_();
    
    // 2. DocumentLock: Container safety, grabbed only for the exact write moment
    const docLock = LockService.getDocumentLock();
    if (!docLock.tryLock(10000)) {
      throw new Error("Spreadsheet container is locked by a background process.");
    }
    
    try {
      // Critical Sheet Writes
      sh.getRange(A1_ALL_RESET).setValues([[0, 0, 0]]);
      SpreadsheetApp.flush();
      Utilities.sleep(150);
      sh.getRange(A1_DYNAMIC).setValue(1);
      sh.getRange(A1_STATIC).setValue(1); 
      sh.getRange(A1_ESI).setValue(1);
    } finally {
      docLock.releaseLock(); // Release container lock immediately after writing
    }

    SpreadsheetApp.getActiveSpreadsheet().toast("Flags successfully refreshed.", "Engine Room", 3);
  } catch (e) {
    console.error("Refresh failed: " + e.message);
    SpreadsheetApp.getActiveSpreadsheet().toast("Error: " + e.message, "Failure", 5);
  } finally {
    scriptLock.releaseLock(); // Release script lock on exit
  }
}

function refreshAllData() {
  withLock_(function () {
    resetFlags_();
    nudge_(A1_DYNAMIC);
    nudge_(A1_STATIC);
    nudge_(A1_ESI);
  });
}

function refreshDynamicData() {
  withLock_(function () { nudge_(A1_DYNAMIC); });
}

function refreshStaticData() {
  withLock_(function () { nudge_(A1_STATIC); });
}

function refreshESI() {
  withLock_(function () { nudge_(A1_ESI); });
}
