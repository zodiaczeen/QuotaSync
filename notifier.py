"""Native Windows desktop notifications for QuotaSync (WinRT Toast + NotifyIcon fallback)."""
from __future__ import annotations

import base64
import os
import subprocess
from xml.sax.saxutils import escape as xml_escape


def _ps_quote(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def send_windows_toast(title: str, body: str) -> bool:
    """Display a non-blocking native Windows toast notification (falls back to NotifyIcon balloon)."""
    if os.environ.get("QUOTASYNC_NO_TOAST") == "1" or os.name != "nt":
        return False

    t_clean = str(title or "QuotaSync")[:80]
    b_clean = str(body or "")[:240]
    t_xml = xml_escape(t_clean)
    b_xml = xml_escape(b_clean)

    ps_script = f"""
$ErrorActionPreference = 'Stop'
$title = {_ps_quote(t_clean)}
$body = {_ps_quote(b_clean)}
$xmlText = @"
<toast>
  <visual>
    <binding template="ToastGeneric">
      <text>{t_xml}</text>
      <text>{b_xml}</text>
    </binding>
  </visual>
  <audio src="ms-winsoundevent:Notification.Default"/>
</toast>
"@
try {{
  [Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime] | Out-Null
  [Windows.Data.Xml.Dom.XmlDocument, Windows.Data.Xml.Dom.XmlDocument, ContentType = WindowsRuntime] | Out-Null
  $doc = New-Object Windows.Data.Xml.Dom.XmlDocument
  $doc.LoadXml($xmlText)
  $toast = New-Object Windows.UI.Notifications.ToastNotification $doc
  $appId = '{{1AC14E77-02E7-4E5D-B744-2EB1AE5198B7}}\\WindowsPowerShell\\v1.0\\powershell.exe'
  [Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier($appId).Show($toast)
}} catch {{
  try {{
    Add-Type -AssemblyName System.Windows.Forms
    Add-Type -AssemblyName System.Drawing
    $n = New-Object System.Windows.Forms.NotifyIcon
    $n.Icon = [System.Drawing.SystemIcons]::Information
    $n.Visible = $true
    $n.ShowBalloonTip(7000, $title, $body, [System.Windows.Forms.ToolTipIcon]::Info)
    Start-Sleep -Seconds 8
    $n.Dispose()
  }} catch {{}}
}}
"""
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    encoded_cmd = base64.b64encode(ps_script.encode("utf-16le")).decode("ascii")
    try:
        subprocess.Popen(
            ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-EncodedCommand", encoded_cmd],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=flags,
            close_fds=True,
        )
        return True
    except Exception:
        return False


def bring_quotasync_to_front() -> bool:
    """Best-effort restore & focus the QuotaSync desktop window on Windows."""
    if os.environ.get("QUOTASYNC_NO_TOAST") == "1" or os.name != "nt":
        return False
    ps_script = r"""
$ErrorActionPreference = 'SilentlyContinue'
Add-Type @"
using System;
using System.Runtime.InteropServices;
public class QSWin {
  [DllImport("user32.dll")] public static extern bool ShowWindowAsync(IntPtr hWnd, int nCmdShow);
  [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr hWnd);
}
"@
$procs = Get-Process | Where-Object { $_.MainWindowHandle -ne 0 -and $_.MainWindowTitle -like '*QuotaSync*' }
foreach ($p in $procs) {
  [QSWin]::ShowWindowAsync($p.MainWindowHandle, 9) | Out-Null
  [QSWin]::SetForegroundWindow($p.MainWindowHandle) | Out-Null
}
"""
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    encoded_cmd = base64.b64encode(ps_script.encode("utf-16le")).decode("ascii")
    try:
        subprocess.Popen(
            ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-EncodedCommand", encoded_cmd],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=flags,
            close_fds=True,
        )
        return True
    except Exception:
        return False
