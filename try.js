// osascript -l JavaScript try.js click X Y | key CODE [cmd] | windows
ObjC.import('CoreGraphics'); ObjC.import('Foundation'); ObjC.import('AppKit');
function post(e) { $.CGEventPost($.kCGHIDEventTap, e); $.NSThread.sleepForTimeInterval(0.08); }
function run(a) {
  if (a[0] == 'click' || a[0] == 'right') {
    const p = $.CGPointMake(+a[1], +a[2]), r = a[0] == 'right';
    post($.CGEventCreateMouseEvent(null, $.kCGEventMouseMoved, p, 0));
    post($.CGEventCreateMouseEvent(null, r ? $.kCGEventRightMouseDown : $.kCGEventLeftMouseDown, p, r ? 1 : 0));
    post($.CGEventCreateMouseEvent(null, r ? $.kCGEventRightMouseUp : $.kCGEventLeftMouseUp, p, r ? 1 : 0));
  } else if (a[0] == 'drag') {
    const p = $.CGPointMake(+a[1], +a[2]);
    post($.CGEventCreateMouseEvent(null, $.kCGEventMouseMoved, p, 0));
    post($.CGEventCreateMouseEvent(null, $.kCGEventLeftMouseDown, p, 0));
    for (let i = 1; i <= 10; i++) post($.CGEventCreateMouseEvent(null, $.kCGEventLeftMouseDragged, $.CGPointMake(+a[1] + (a[3] - a[1]) * i / 10, +a[2] + (a[4] - a[2]) * i / 10), 0));
    post($.CGEventCreateMouseEvent(null, $.kCGEventLeftMouseUp, $.CGPointMake(+a[3], +a[4]), 0));
  } else if (a[0] == 'key') {
    for (const down of [true, false]) { const e = $.CGEventCreateKeyboardEvent(null, +a[1], down); if (a[2] == 'cmd') $.CGEventSetFlags(e, $.kCGEventFlagMaskCommand); if (a[2] == 'none' || !a[2]) $.CGEventSetFlags(e, 0); post(e); }
  } else {
    const list = ObjC.deepUnwrap($.CFBridgingRelease ? $.CFBridgingRelease($.CGWindowListCopyWindowInfo(1, 0)) : ObjC.castRefToObject($.CGWindowListCopyWindowInfo(1, 0)));
    return list.filter(w => /ytmusicfs/i.test(w.kCGWindowOwnerName)).map(w => [w.kCGWindowNumber, w.kCGWindowLayer, w.kCGWindowName, JSON.stringify(w.kCGWindowBounds)].join(' ')).join('\n');
  }
}
