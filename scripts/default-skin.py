#!/usr/bin/env python3
"""Draws the skin of YTMusicFS: gui/assets/default.wsz.

It has the layout of classic Winamp skins and none of their pictures. Needs Pillow. The same
version of Pillow always writes the same file.
"""

import io
import sys
import zipfile
from pathlib import Path

from PIL import Image, ImageDraw

# Colors of the metal, from the darkest to the lightest.
BLACK = (5, 7, 8)
EDGE = (13, 14, 17)
SHADOW = (24, 25, 30)
BOTTOM = (36, 38, 45)
METAL = (48, 50, 59)
TOP = (61, 64, 75)
LIGHT = (104, 108, 124)
SHINE = (158, 163, 181)
WHITE = (238, 240, 247)
# What glows.
RED = (255, 74, 82)
DARK_RED = (150, 32, 44)
MINT = (72, 240, 168)
DARK_MINT = (18, 66, 50)
AMBER = (255, 190, 72)

LETTERS = {
    "a": ".XX. X..X XXXX X..X X..X",
    "b": "XXX. X..X XXX. X..X XXX.",
    "c": ".XXX X... X... X... .XXX",
    "d": "XXX. X..X X..X X..X XXX.",
    "e": "XXXX X... XXX. X... XXXX",
    "f": "XXXX X... XXX. X... X...",
    "g": ".XXX X... X.XX X..X .XXX",
    "h": "X..X X..X XXXX X..X X..X",
    "i": ".XXX ..X. ..X. ..X. .XXX",
    "j": "..XX ...X ...X X..X .XX.",
    "k": "X..X X.X. XX.. X.X. X..X",
    "l": "X... X... X... X... XXXX",
    "m": "X..X XXXX XXXX X..X X..X",
    "n": "X..X XX.X X.XX X..X X..X",
    "o": ".XX. X..X X..X X..X .XX.",
    "p": "XXX. X..X XXX. X... X...",
    "q": ".XX. X..X X..X X.X. .X.X",
    "r": "XXX. X..X XXX. X.X. X..X",
    "s": ".XXX X... .XX. ...X XXX.",
    "t": ".XXX ..X. ..X. ..X. ..X.",
    "u": "X..X X..X X..X X..X .XX.",
    "v": "X..X X..X X..X .XX. .XX.",
    "w": "X..X X..X XXXX XXXX X..X",
    "x": "X..X X..X .XX. X..X X..X",
    "y": "X..X X..X .XX. .X.. .X..",
    "z": "XXXX ...X .XX. X... XXXX",
    '"': "X.X. X.X. .... .... ....",
    "@": ".XX. X.XX X.XX X... .XX.",
    "0": ".XX. X.XX X..X XX.X .XX.",
    "1": "..X. .XX. ..X. ..X. .XXX",
    "2": "XXX. ...X .XX. X... XXXX",
    "3": "XXX. ...X .XX. ...X XXX.",
    "4": "X..X X..X XXXX ...X ...X",
    "5": "XXXX X... XXX. ...X XXX.",
    "6": ".XX. X... XXX. X..X .XX.",
    "7": "XXXX ...X ..X. .X.. .X..",
    "8": ".XX. X..X .XX. X..X .XX.",
    "9": ".XX. X..X .XXX ...X .XX.",
    "…": ".... .... .... .... X.X.",
    ".": ".... .... .... .... .X..",
    ":": ".... .X.. .... .X.. ....",
    "(": "..X. .X.. .X.. .X.. ..X.",
    ")": ".X.. ..X. ..X. ..X. .X..",
    "-": ".... .... .XX. .... ....",
    "'": ".X.. .X.. .... .... ....",
    "!": ".X.. .X.. .X.. .... .X..",
    "_": ".... .... .... .... XXXX",
    "+": ".... ..X. .XXX ..X. ....",
    "\\": "X... X... .XX. ...X ...X",
    "/": "...X ...X .XX. X... X...",
    "[": ".XX. .X.. .X.. .X.. .XX.",
    "]": ".XX. ..X. ..X. ..X. .XX.",
    "^": "..X. .X.X .... .... ....",
    "&": ".X.. X.X. .X.X X.X. .X.X",
    "%": "X..X ...X .XX. X... X..X",
    ",": ".... .... .... ..X. .X..",
    "=": ".... .XXX .... .XXX ....",
    "$": ".XXX X.X. .XXX ..XX XXX.",
    "#": ".X.X XXXX .X.X XXXX .X.X",
    "å": ".XX. .... .XXX X..X .XXX",
    "ö": "X..X .... .XX. X..X .XX.",
    "ä": "X..X .... .XXX X..X .XXX",
    "?": "XXX. ...X .XX. .... .X..",
    "*": ".... X.X. .X.. X.X. ....",
}
ROWS = ["abcdefghijklmnopqrstuvwxyz\"@", "0123456789….:()-'!_+\\/[]^&%,=$#", "åöä?*"]

# Which of the seven parts of a digit glow, from the top to the middle.
DIGITS = ["abcdef", "bc", "abged", "abgcd", "fgbc", "afgcd", "afgedc", "abc", "abcdefg", "abcdfg"]
PARTS = {
    "a": (2, 0, 6, 1),
    "b": (6, 1, 7, 5),
    "c": (6, 7, 7, 11),
    "d": (2, 11, 6, 12),
    "e": (1, 7, 2, 11),
    "f": (1, 1, 2, 5),
    "g": (2, 6, 6, 6),
}

ICONS = {
    "previous": ["X....X", "X...XX", "X..XXX", "X.XXXX", "X..XXX", "X...XX", "X....X"],
    "play": ["X.....", "XXX...", "XXXXX.", "XXXXXX", "XXXXX.", "XXX...", "X....."],
    "pause": ["XX..XX"] * 7,
    "stop": ["XXXXXX"] * 6,
    "next": ["X....X", "XX...X", "XXX..X", "XXXX.X", "XXX..X", "XX...X", "X....X"],
    "eject": ["...X...", "..XXX..", ".XXXXX.", "XXXXXXX", ".......", "XXXXXXX"],
}
TINY = {
    "previous": ["X...X", "X..XX", "X.XXX", "X..XX", "X...X"],
    "play": ["X....", "XXX..", "XXXXX", "XXX..", "X...."],
    "pause": ["XX.XX"] * 5,
    "stop": ["XXXXX"] * 5,
    "next": ["X...X", "XX..X", "XXX.X", "XX..X", "X...X"],
    "eject": ["..X..", ".XXX.", "XXXXX", ".....", "XXXXX"],
}


def mix(one, other, part):
    return tuple(round(a + (b - a) * part) for a, b in zip(one, other))


class Sheet:
    def __init__(self, width, height, color=METAL):
        self.image = Image.new("RGB", (width, height), color)
        self.pen = ImageDraw.Draw(self.image)

    def fill(self, x, y, width, height, color):
        self.pen.rectangle((x, y, x + width - 1, y + height - 1), fill=color)

    def fade(self, x, y, width, height, top, bottom):
        for row in range(height):
            self.fill(x, y + row, width, 1, mix(top, bottom, row / max(height - 1, 1)))

    def dot(self, x, y, color):
        self.image.putpixel((x, y), color)

    def edge(self, x, y, width, height, light, dark):
        """A line around a place: light above and on the left, dark below and on the right."""
        self.fill(x, y, width, 1, light)
        self.fill(x, y, 1, height, light)
        self.fill(x, y + height - 1, width, 1, dark)
        self.fill(x + width - 1, y, 1, height, dark)

    def raised(self, x, y, width, height, held=False):
        """A button."""
        self.edge(x, y, width, height, EDGE, EDGE)
        if held:
            self.fade(x + 1, y + 1, width - 2, height - 2, SHADOW, METAL)
            self.edge(x + 1, y + 1, width - 2, height - 2, EDGE, LIGHT)
        else:
            self.fade(x + 1, y + 1, width - 2, height - 2, LIGHT, METAL)
            self.edge(x + 1, y + 1, width - 2, height - 2, SHINE, SHADOW)

    def display(self, x, y, width, height):
        """A dark place where something glows."""
        self.edge(x - 1, y - 1, width + 2, height + 2, EDGE, LIGHT)
        self.fill(x, y, width, height, BLACK)

    def shape(self, x, y, rows, color):
        for down, row in enumerate(rows):
            for right, pixel in enumerate(row):
                if pixel == "X":
                    self.dot(x + right, y + down, color)

    def write(self, x, y, text, color):
        for index, letter in enumerate(text.lower()):
            if letter != " ":
                self.shape(x + index * 5, y, LETTERS[letter].split(), color)

    def middle(self, x, y, width, text, color):
        self.write(x + (width - len(text) * 5 + 1) // 2, y, text, color)

    def heading(self, x, y, width, text, color, line):
        """Wide letters between two lines."""
        size = len(text) * 7 - 1
        start = x + (width - size) // 2
        for index, letter in enumerate(text.lower()):
            rows = LETTERS[letter].split()
            self.shape(start + index * 7, y + 1, rows, color)
            self.shape(start + index * 7 + 1, y + 1, rows, color)
        for left, right in [(x, start - 5), (start + size + 5, x + width)]:
            self.lines(left, y, right - left, line)

    def lines(self, x, y, width, line):
        self.fill(x, y + 1, width, 1, line)
        self.fill(x, y + 2, width, 1, mix(line, BLACK, 0.6))
        self.fill(x, y + 4, width, 1, line)
        self.fill(x, y + 5, width, 1, mix(line, BLACK, 0.6))

    def frame(self, x, y, width, height):
        self.fade(x, y, width, height, TOP, BOTTOM)
        self.edge(x, y, width, height, EDGE, EDGE)
        self.edge(x + 1, y + 1, width - 2, height - 2, LIGHT, SHADOW)


def small(sheet, x, y, icon, held):
    """One of the buttons in a title, 9 by 9 pixels."""
    sheet.fade(x, y, 9, 9, SHADOW if held else LIGHT, METAL)
    sheet.edge(x, y, 9, 9, EDGE, EDGE)
    sheet.shape(x + 2, y + 2, icon, RED if held else WHITE)


NOTE = ["..XXX", "..X.X", "..X..", "XXX..", "XX..."]
LINE = [".....", ".....", ".....", ".....", "XXXXX"]
SHADE = ["XXXXX", "XXXXX", ".....", ".....", "....."]
BACK = ["XXXXX", "XXXXX", "X...X", "X...X", "XXXXX"]
CROSS = ["X...X", ".X.X.", "..X..", ".X.X.", "X...X"]


def title(sheet, x, y, text, has_focus, buttons):
    """A title of 275 by 14 pixels."""
    sheet.fade(x, y, 275, 14, TOP if has_focus else METAL, BOTTOM)
    sheet.edge(x, y, 275, 14, EDGE, EDGE)
    sheet.fill(x + 1, y + 1, 273, 1, LIGHT)
    sheet.fill(x + 1, y + 1, 1, 13, LIGHT)
    sheet.fill(x + 273, y + 1, 1, 13, SHADOW)
    line = RED if has_focus else LIGHT
    first = 18 if len(buttons) == 4 else 6
    last = 240 if len(buttons) == 4 else 250
    if text:
        color = WHITE if has_focus else SHINE
        sheet.heading(x + first, y + 3, last - first, text, color, line)
    for place, icon in buttons:
        small(sheet, x + place, y + 3, icon, False)


def main_sheet():
    sheet = Sheet(275, 116)
    sheet.frame(0, 0, 275, 116)
    sheet.display(10, 22, 93, 43)
    sheet.fill(18, 22, 1, 43, SHADOW)
    sheet.display(109, 23, 156, 12)
    sheet.display(109, 41, 19, 10)
    sheet.write(130, 43, "kbps", SHINE)
    sheet.display(154, 41, 14, 10)
    sheet.write(170, 43, "khz", SHINE)
    # The colon of the clock.
    sheet.fill(73, 30, 2, 2, MINT)
    sheet.fill(73, 34, 2, 2, MINT)
    sheet.edge(12, 84, 250, 1, SHADOW, SHADOW)
    sheet.edge(12, 85, 250, 1, LIGHT, LIGHT)
    # Opens the page of the app.
    sheet.edge(252, 90, 14, 16, EDGE, LIGHT)
    sheet.fade(253, 91, 12, 14, DARK_RED, RED)
    sheet.shape(256, 95, ["X.....", "XXX...", "XXXXX.", "XXXXXX", "XXXXX.", "XXX...", "X....."], WHITE)
    return sheet


def title_sheet():
    sheet = Sheet(344, 87)
    for y, icons in [(0, [NOTE, LINE, CROSS]), (9, [NOTE, LINE, CROSS])]:
        for index, icon in enumerate(icons):
            small(sheet, index * 9, y, icon, y == 9)
    for x, held in [(0, False), (9, True)]:
        small(sheet, x, 18, SHADE, held)
        small(sheet, x, 27, BACK, held)
    sheet.fill(0, 36, 17, 7, BLACK)
    sheet.fill(1, 39, 15, 1, SHADOW)
    for x in [17, 20, 23]:
        sheet.fade(x, 36, 3, 7, WHITE, RED)

    buttons = [(6, NOTE), (244, LINE), (254, SHADE), (264, CROSS)]
    for y, has_focus in [(0, True), (15, False), (57, True), (72, False)]:
        title(sheet, 27, y, "ytmusicfs", has_focus, buttons)
    buttons[2] = (254, BACK)
    for y, has_focus in [(29, True), (42, False)]:
        title(sheet, 27, y, "", has_focus, buttons)
        color = WHITE if has_focus else SHINE
        for index, letter in enumerate("ytmfs"):
            sheet.write(27 + 20 + index * 6, y + 4, letter, color)
        sheet.lines(27 + 53, y + 3, 20, RED if has_focus else LIGHT)
        sheet.display(27 + 78, y + 3, 40, 8)
        sheet.display(27 + 125, y + 3, 33, 8)
        sheet.dot(27 + 145, y + 5, MINT)
        sheet.dot(27 + 145, y + 7, MINT)
        for place, name in zip([170, 178, 187, 196, 206, 216], TINY):
            sheet.shape(27 + place, y + 4, TINY[name], color)
        sheet.display(27 + 226, y + 4, 17, 7)

    letters = [("o", 3), ("a", 11), ("i", 18), ("d", 25), ("v", 33)]
    for x, color in [(304, SHINE), (312, SHADOW)]:
        sheet.fill(x, 0, 8, 43, BLACK)
        for letter, y in letters:
            sheet.write(x + 2, y + 1, letter, color)
    for x in range(304, 344, 8):
        sheet.fill(x, 44, 8, 43, BLACK)
        for letter, y in letters:
            sheet.write(x + 2, y + 45, letter, RED if x == 304 + 8 * letters.index((letter, y)) else SHINE)
    return sheet


def button_sheet():
    sheet = Sheet(136, 36)
    for held in [False, True]:
        for index, (name, icon) in enumerate(ICONS.items()):
            x, y, width, height = index * 23, 18 * held, 23, 18
            if name == "next":
                width = 22
            if name == "eject":
                x, y, width, height = 114, 16 * held, 22, 16
            sheet.raised(x, y, width, height, held)
            color = RED if held or name == "play" else WHITE
            left = x + (width - len(icon[0])) // 2
            above = y + (height - len(icon)) // 2
            sheet.shape(left + 1, above + 1, icon, EDGE)
            sheet.shape(left, above, icon, color)
    return sheet


def digit_sheet():
    sheet = Sheet(108, 13, BLACK)
    for digit, parts in enumerate(DIGITS):
        for part, place in PARTS.items():
            left, above, right, below = place
            color = MINT if part in parts else mix(BLACK, DARK_MINT, 0.35)
            sheet.pen.rectangle((digit * 9 + left, above, digit * 9 + right, below), fill=color)
    sheet.fill(99 + 1, 6, 6, 1, MINT)
    return sheet


def text_sheet():
    sheet = Sheet(155, 18, BLACK)
    for row, letters in enumerate(ROWS):
        sheet.write(0, row * 6, letters, MINT)
    return sheet


def state_sheet():
    sheet = Sheet(42, 9, BLACK)
    sheet.shape(1, 1, ["X....", "XXX..", "XXXXX", "XXXXX", "XXXXX", "XXX..", "X...."], MINT)
    sheet.shape(10, 1, ["XX.XX"] * 7, AMBER)
    sheet.shape(19, 2, ["XXXXXX"] * 6, RED)
    sheet.fill(36, 2, 2, 5, MINT)
    sheet.fill(39, 2, 2, 5, RED)
    return sheet


def channel_sheet():
    sheet = Sheet(58, 24)
    sheet.fade(0, 0, 58, 12, mix(TOP, BOTTOM, 0.38), mix(TOP, BOTTOM, 0.45))
    sheet.fade(0, 12, 58, 12, mix(TOP, BOTTOM, 0.38), mix(TOP, BOTTOM, 0.45))
    for y, color in [(0, MINT), (12, SHADOW)]:
        sheet.write(0, y + 2, "stereo", color)
        sheet.write(29 + 4, y + 2, "mono", color)
    return sheet


def knob(sheet, x, y, width, height, held):
    sheet.raised(x, y, width, height, held)
    middle = x + width // 2
    for place in [middle - 2, middle, middle + 2]:
        sheet.fill(place, y + 3, 1, height - 6, RED if held else EDGE)


def position_sheet():
    sheet = Sheet(307, 10)
    color = mix(TOP, BOTTOM, 0.68)
    sheet.fill(0, 0, 307, 10, color)
    sheet.display(1, 2, 246, 6)
    sheet.fill(3, 4, 242, 1, DARK_RED)
    knob(sheet, 248, 0, 29, 10, False)
    knob(sheet, 278, 0, 29, 10, True)
    return sheet


def heat(part):
    """From green over yellow to red."""
    return mix(MINT, AMBER, part * 2) if part < 0.5 else mix(AMBER, RED, part * 2 - 1)


def level_sheet(is_balance):
    sheet = Sheet(68, 433, mix(TOP, BOTTOM, 0.55))
    left, width = (9, 38) if is_balance else (0, 68)
    for level in range(28):
        y = level * 15
        sheet.display(left + 1, y + 4, width - 4, 5)
        part = level / 27
        if is_balance:
            size = round((width - 8) / 2 * part)
            sheet.fill(left + width // 2 - 1 - size, y + 5, size * 2 + 1, 3, heat(part))
        else:
            sheet.fill(left + 2, y + 5, max(round((width - 6) * part), 1), 3, heat(part))
    knob(sheet, 15, 422, 14, 11, False)
    knob(sheet, 0, 422, 14, 11, True)
    return sheet


def switch(sheet, x, y, width, height, text, held, on):
    sheet.raised(x, y, width, height, held)
    left = x + 3
    if width > 26:
        sheet.fill(left + 1, y + height // 2 - 1, 3, 3, RED if on else EDGE)
        left += 6
        sheet.middle(left, y + (height - 5) // 2, x + width - 2 - left, text, WHITE)
    else:
        sheet.middle(x + 1, y + (height - 5) // 2, width - 1, text, RED if on else WHITE)


def switch_sheet():
    sheet = Sheet(92, 85)
    for y, held, on in [(0, 0, 0), (15, 1, 0), (30, 0, 1), (45, 1, 1)]:
        switch(sheet, 0, y, 28, 15, "rep", held, on)
        switch(sheet, 28, y, 47, 15, "shuffle", held, on)
    for y, on in [(61, 0), (73, 1)]:
        for x, held in [(0, 0), (46, 1)]:
            switch(sheet, x, y, 23, 12, "eq", held, on)
            switch(sheet, x + 23, y, 23, 12, "pl", held, on)
    return sheet


BANDS = ["60", "170", "310", "600", "1k", "3k", "6k", "12k", "14k", "16k"]


def equalizer_sheet():
    sheet = Sheet(275, 315)
    sheet.frame(0, 0, 275, 116)
    sheet.display(86, 17, 113, 19)
    for text, y in [("+12 db", 38), ("0 db", 67), ("-12 db", 97)]:
        sheet.write(76 - len(text) * 5, y, text, SHINE)
    sheet.middle(10, 105, 36, "preamp", SHINE)
    for index, band in enumerate(BANDS):
        sheet.middle(76 + index * 18, 105, 18, band, SHINE)
    for held in [0, 1]:
        small(sheet, 0, 116 + 9 * held, CROSS, held)
    for x, held, on in [(10, 0, 0), (128, 1, 0), (69, 0, 1), (187, 1, 1)]:
        switch(sheet, x, 119, 26, 12, "on", held, on)
        switch(sheet, x + 26, 119, 32, 12, "auto", held, on)
    buttons = [(254, SHADE), (264, CROSS)]
    title(sheet, 0, 134, "equalizer", True, buttons)
    title(sheet, 0, 149, "equalizer", False, buttons)
    knob(sheet, 0, 164, 11, 11, False)
    knob(sheet, 0, 176, 11, 11, True)
    for level in range(28):
        x, y = 13 + level % 14 * 15, 164 + level // 14 * 65
        # The metal goes on behind the slider.
        first, last = mix(TOP, BOTTOM, 38 / 115), mix(TOP, BOTTOM, 100 / 115)
        sheet.fade(x, y, 15, 63, first, last)
        sheet.display(x + 5, y + 1, 4, 61)
        size = max(round(57 * level / 27), 1)
        for row in range(size):
            sheet.fill(x + 6, y + 60 - row, 2, 1, heat(row / 57))
    for held in [0, 1]:
        sheet.raised(224, 164 + 12 * held, 44, 12, held)
        sheet.middle(224, 164 + 12 * held + 3, 44, "presets", RED if held else WHITE)
    sheet.fill(0, 294, 113, 19, BLACK)
    for x in range(2, 113, 12):
        sheet.fill(x, 294, 1, 19, mix(BLACK, METAL, 0.6))
    for row in range(19):
        sheet.dot(115, 294 + row, heat(1 - row / 18))
    sheet.fill(0, 314, 113, 1, LIGHT)
    return sheet


def shade_sheet():
    sheet = Sheet(275, 82)
    buttons = [(254, BACK), (264, CROSS)]
    for y, has_focus in [(0, True), (15, False)]:
        title(sheet, 0, y, "", has_focus, buttons)
        color = WHITE if has_focus else SHINE
        sheet.write(8, y + 4, "equalizer", color)
        sheet.display(61, y + 4, 97, 6)
        sheet.display(164, y + 4, 43, 6)
        sheet.lines(212, y + 3, 38, RED if has_focus else LIGHT)
    for x in [1, 4, 7, 11, 14, 17]:
        sheet.fade(x, 30, 3, 7, WHITE, RED)
    small(sheet, 1, 38, SHADE, True)
    small(sheet, 1, 47, BACK, True)
    small(sheet, 11, 38, CROSS, False)
    small(sheet, 11, 47, CROSS, True)
    return sheet


def list_button(sheet, x, y, words, held=False):
    sheet.raised(x, y, 22, 18, held)
    lines = words.split()
    first = 6 if len(lines) == 1 else 3
    for index, word in enumerate(lines):
        sheet.middle(x, y + first + index * 6, 23, word, RED if held else WHITE)


def list_sheet():
    sheet = Sheet(280, 186)
    top, side = mix(TOP, METAL, 0.4), METAL
    for y, has_focus in [(0, True), (21, False)]:
        line = RED if has_focus else LIGHT
        sheet.fade(0, y, 178, 20, TOP if has_focus else METAL, side)
        for x, width in [(0, 25), (26, 100), (127, 25), (153, 25)]:
            sheet.fill(x, y, width, 1, EDGE)
            sheet.fill(x, y + 1, width, 1, LIGHT)
            sheet.fill(x, y + 18, width, 1, EDGE)
            sheet.fill(x, y + 19, width, 1, BLACK)
        sheet.lines(8, y + 3, 17, line)
        sheet.heading(26, y + 3, 100, "playlist", WHITE if has_focus else SHINE, line)
        sheet.lines(127, y + 3, 25, line)
        sheet.lines(153, y + 3, 1, line)
        sheet.fill(0, y, 1, 20, EDGE)
        sheet.fill(1, y + 1, 1, 19, LIGHT)
        sheet.fill(177, y, 1, 20, EDGE)
        sheet.fill(176, y + 1, 1, 19, SHADOW)
        sheet.fill(11, y + 18, 1, 2, EDGE)
        sheet.fill(2, y + 18, 9, 2, side)
        sheet.fill(159, y + 18, 17, 2, side)
        sheet.fill(158, y + 18, 1, 2, LIGHT)
        small(sheet, 153 + 4, y + 3, SHADE, False)
        small(sheet, 153 + 14, y + 3, CROSS, False)
    # The sides.
    sheet.fill(0, 42, 12, 29, side)
    for x, color in [(0, EDGE), (1, LIGHT), (11, EDGE)]:
        sheet.fill(x, 42, 1, 29, color)
    sheet.fill(31, 42, 20, 29, side)
    for x, color in [(31, LIGHT), (35, EDGE), (44, LIGHT), (49, SHADOW), (50, EDGE)]:
        sheet.fill(x, 42, 1, 29, color)
    sheet.fill(36, 42, 8, 29, BLACK)
    small(sheet, 52, 42, CROSS, True)
    small(sheet, 62, 42, SHADE, True)
    small(sheet, 150, 42, BACK, True)
    for x, held in [(52, False), (61, True)]:
        sheet.raised(x, 53, 8, 18, held)
        for row in [6, 8, 10]:
            sheet.fill(x + 2, 53 + row, 4, 1, RED if held else EDGE)
    # The title alone.
    for y, has_focus in [(42, True), (57, False)]:
        for x, width in [(72, 25), (99, 50)]:
            sheet.fade(x, y, width, 14, TOP if has_focus else METAL, BOTTOM)
            sheet.fill(x, y, width, 1, EDGE)
            sheet.fill(x, y + 13, width, 1, EDGE)
            sheet.fill(x, y + 2, width, 10, BLACK)
        sheet.fade(128, y + 1, 21, 12, TOP if has_focus else METAL, BOTTOM)
        sheet.fill(148, y, 1, 14, EDGE)
        small(sheet, 128, y + 3, BACK, False)
        small(sheet, 138, y + 3, CROSS, False)
    # The left end has no pair without the keyboard.
    sheet.fill(72, 42, 1, 14, EDGE)
    sheet.fill(73, 43, 2, 12, METAL)
    # The bottom.
    for x, y, width in [(0, 72, 125), (126, 72, 150), (179, 0, 25), (205, 0, 75)]:
        sheet.fade(x, y, width, 38, side, BOTTOM)
        sheet.fill(x, y, width, 1, LIGHT)
        sheet.fill(x, y + 36, width, 1, SHADOW)
        sheet.fill(x, y + 37, width, 1, EDGE)
    sheet.fill(0, 72, 1, 38, EDGE)
    sheet.fill(1, 72, 1, 37, LIGHT)
    sheet.fill(2, 72, 9, 1, side)
    sheet.fill(275, 72, 1, 38, EDGE)
    sheet.fill(274, 72, 1, 37, SHADOW)
    sheet.fill(126 + 131, 72, 17, 1, side)
    sheet.display(207, 10, 71, 18)
    for x, words in [(14, "add"), (43, "rem"), (72, "sel"), (101, "misc")]:
        list_button(sheet, x, 80, words)
    list_button(sheet, 126 + 106, 80, "list opts")
    sheet.display(126 + 5, 80, 92, 10)
    sheet.display(126 + 64, 94, 33, 9)
    sheet.dot(126 + 81, 96, MINT)
    sheet.dot(126 + 81, 98, MINT)
    for place, name in zip(range(5, 65, 10), TINY):
        sheet.shape(126 + place, 97, TINY[name], WHITE)
    sheet.shape(126 + 135, 74, ["...X....", "..XXX...", ".XXXXX..", "XXXXXXX."], SHINE)
    sheet.shape(126 + 135, 81, ["XXXXXXX.", ".XXXXX..", "..XXX...", "...X...."], SHINE)
    for row in range(12):
        for column in range(row % 2, 12, 3):
            if column + row >= 11 and (row + column) % 3 == 2:
                sheet.dot(126 + 134 + column, 94 + row, SHINE)
    # What opens from the buttons.
    drawers = [
        (0, 48, 54, ["add url", "add dir", "add file"]),
        (54, 100, 72, ["rem all", "crop", "rem sel", "rem misc"]),
        (104, 150, 54, ["inv sel", "sel zero", "sel all"]),
        (154, 200, 54, ["sort list", "file info", "misc opts"]),
        (204, 250, 54, ["new list", "save list", "load list"]),
    ]
    for x, bar, height, names in drawers:
        for index, words in enumerate(names):
            list_button(sheet, x, 111 + index * 19, words)
            list_button(sheet, x + 23, 111 + index * 19, words, True)
        sheet.fade(bar, 111, 3, height, SHINE, METAL)
        sheet.edge(bar, 111, 3, height, EDGE, EDGE)
    return sheet


def panel_sheet():
    """Everything around the panels that are not a part of Winamp 2 itself."""
    sheet = Sheet(210, 109, BLACK)
    side = METAL
    for y, has_focus in [(0, True), (21, False)]:
        line = RED if has_focus else LIGHT
        above = TOP if has_focus else METAL
        for x in range(0, 156, 26):
            sheet.fade(x, y, 25, 20, above, side)
            sheet.fill(x, y, 25, 1, EDGE)
            sheet.fill(x, y + 1, 25, 1, LIGHT)
            sheet.fill(x, y + 18, 25, 1, EDGE)
            sheet.fill(x, y + 19, 25, 1, BLACK)
        for x, width in [(8, 17), (26, 20), (83, 20), (104, 25), (130, 10)]:
            sheet.lines(x, y + 3, width, line)
        sheet.fill(0, y, 1, 20, EDGE)
        sheet.fill(1, y + 1, 1, 19, LIGHT)
        sheet.fill(2, y + 18, 8, 2, side)
        sheet.fill(10, y + 18, 1, 2, EDGE)
        sheet.fill(147, y + 18, 1, 2, LIGHT)
        sheet.fill(148, y + 18, 5, 2, side)
        sheet.fill(153, y + 1, 1, 19, SHADOW)
        sheet.fill(154, y, 1, 20, EDGE)
        small(sheet, 130 + 14, y + 3, CROSS, False)
        # Each letter ends where the color of the first pixel is again.
        color = WHITE if has_focus else SHINE
        for index, letter in enumerate("abcdefghijklmnopqrstuvwxyz"):
            x, first = 1 + index * 8, 88 if has_focus else 96
            for row in range(7):
                sheet.fill(x, first + row, 7, 1, mix(above, side, (row + 4) / 19))
            rows = LETTERS[letter].split()
            sheet.shape(x + 1, first, rows, color)
            sheet.shape(x + 2, first, rows, color)
    # The sides, and their last parts above the bottom.
    for x, height in [(127, 29), (158, 24)]:
        sheet.fill(x, 42, 11, height, side)
        for column, color in [(0, EDGE), (1, LIGHT), (10, EDGE)]:
            sheet.fill(x + column, 42, 1, height, color)
    for x, height in [(139, 29), (170, 24)]:
        sheet.fill(x, 42, 8, height, side)
        for column, color in [(0, LIGHT), (6, SHADOW), (7, EDGE)]:
            sheet.fill(x + column, 42, 1, height, color)
    small(sheet, 148, 42, CROSS, True)
    for x, y, width in [(0, 42, 125), (0, 57, 125), (127, 72, 25)]:
        sheet.fade(x, y, width, 14, side, BOTTOM)
        sheet.fill(x, y, width, 1, LIGHT)
        sheet.fill(x, y + 12, width, 1, SHADOW)
        sheet.fill(x, y + 13, width, 1, EDGE)
    sheet.fill(0, 42, 1, 14, EDGE)
    sheet.fill(1, 42, 1, 13, LIGHT)
    sheet.fill(2, 42, 9, 1, side)
    sheet.fill(124, 57, 1, 14, EDGE)
    sheet.fill(123, 57, 1, 13, SHADOW)
    sheet.fill(118, 57, 5, 1, side)
    for row in range(9):
        for column in range(9 - row, 9):
            if (row + column) % 3 == 0:
                sheet.dot(113 + column, 60 + row, SHINE)
    return sheet


def color_file():
    spectrum = [heat(1 - row / 15) for row in range(16)]
    wave = [mix(WHITE, MINT, step / 4) for step in range(5)]
    colors = [BLACK, mix(BLACK, METAL, 0.6), *spectrum, *wave, WHITE]
    return "".join("{},{},{}\r\n".format(*color) for color in colors)


def list_file():
    names = {"Normal": MINT, "Current": WHITE, "NormalBG": BLACK, "SelectedBG": DARK_RED}
    lines = ["{}=#{:02X}{:02X}{:02X}".format(name, *color) for name, color in names.items()]
    return "\r\n".join(["[Text]", *lines, "Font=Arial", ""])


def main():
    target = Path(__file__).parent.parent / "gui/assets/default.wsz"
    sheets = {
        "main": main_sheet(),
        "titlebar": title_sheet(),
        "cbuttons": button_sheet(),
        "nums_ex": digit_sheet(),
        "text": text_sheet(),
        "playpaus": state_sheet(),
        "monoster": channel_sheet(),
        "posbar": position_sheet(),
        "volume": level_sheet(False),
        "balance": level_sheet(True),
        "shufrep": switch_sheet(),
        "eqmain": equalizer_sheet(),
        "eq_ex": shade_sheet(),
        "pledit": list_sheet(),
        "gen": panel_sheet(),
    }
    files = {"viscolor.txt": color_file().encode(), "pledit.txt": list_file().encode()}
    for name, sheet in sheets.items():
        picture = io.BytesIO()
        sheet.image.save(picture, "PNG", optimize=True)
        files[f"{name}.png"] = picture.getvalue()
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as skin:
        for name, content in sorted(files.items()):
            skin.writestr(zipfile.ZipInfo(name, (2000, 1, 1, 0, 0, 0)), content)
    print(f"{target}: {target.stat().st_size} bytes")
    if len(sys.argv) > 1:
        for name, sheet in sheets.items():
            sheet.image.save(Path(sys.argv[1]) / f"{name}.png")


if __name__ == "__main__":
    main()
