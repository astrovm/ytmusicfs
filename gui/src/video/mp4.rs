//! Finds the pictures in the MP4 files of YouTube. Such a file is made of parts of some seconds,
//! and each of them can be shown without the others. A list of them is at its start.

use std::ops::Range;

/// More bytes than some seconds of a video have. Larger parts would only need memory.
const LARGEST: u32 = 1 << 24;
/// More pictures than a part has.
const MOST: usize = 1 << 16;

/// A part of the file. Times are in the units of [`Index::scale`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Part {
    /// Its first byte.
    pub start: u64,
    pub size: u64,
    pub time: u64,
}

/// The parts of a file, in the order of their time.
#[derive(Debug, PartialEq, Eq)]
pub struct Index {
    /// How many units a second has.
    pub scale: u32,
    parts: Vec<Part>,
}

/// A picture that is still compressed.
#[derive(Debug, PartialEq, Eq)]
pub struct Sample {
    /// Where it is in its part.
    pub place: Range<usize>,
    pub time: u64,
}

impl Index {
    /// Reads the list of the parts, if this much of the file has all of it.
    pub fn read(head: &[u8]) -> Option<Self> {
        let (_, place) = boxes(head, 0..head.len()).find(|found| found.0 == *b"sidx")?;
        let first = u64::try_from(place.end).ok()?;
        let mut numbers = Numbers(head.get(place)?);
        let is_wide = numbers.version()? > 0;
        numbers.skip(4)?;
        let scale = numbers.short()?;
        let mut time = numbers.any(is_wide)?;
        let mut start = first.checked_add(numbers.any(is_wide)?)?;
        let count = numbers.short()? & 0xffff;
        let parts = (0..count).map(|_| {
            let size = numbers.short()?;
            let length = numbers.short()?;
            numbers.skip(4)?;
            // The first bit of a much larger one says that this is another list.
            let size = Some(size).filter(|size| *size <= LARGEST)?.into();
            let part = Part { start, size, time };
            start = start.checked_add(size)?;
            time = time.checked_add(length.into())?;
            Some(part)
        });
        let parts = parts.collect::<Option<Vec<_>>>()?;
        (scale > 0 && !parts.is_empty()).then_some(Self { scale, parts })
    }

    /// The number of the part with the picture for this time.
    pub fn at(&self, time: u64) -> usize {
        let later = self.parts.partition_point(|part| part.time <= time);
        later.saturating_sub(1)
    }

    pub fn part(&self, number: usize) -> Option<Part> {
        self.parts.get(number).copied()
    }
}

/// Lists the pictures in a part, if there are any.
pub fn samples(part: &[u8]) -> Option<Vec<Sample>> {
    let whole = 0..part.len();
    let moofs = boxes(part, whole).filter(|found| found.0 == *b"moof");
    let mut samples = Vec::new();
    for (_, moof) in moofs {
        let start = moof.start - HEAD;
        let (_, traf) = boxes(part, moof).find(|found| found.0 == *b"traf")?;
        let find = |name: &[u8; 4]| {
            let (_, place) = boxes(part, traf.clone()).find(|found| found.0 == *name)?;
            part.get(place).map(Numbers)
        };
        let usual = read_usual(find(b"tfhd")?)?;
        let mut times = find(b"tfdt")?;
        let is_wide = times.version()? > 0;
        let time = times.any(is_wide)?;
        read_run(find(b"trun")?, usual, start, time, part.len(), &mut samples)?;
    }
    (!samples.is_empty()).then_some(samples)
}

/// How long the pictures are there, and how many bytes each has, where nothing else says it.
type Usual = [Option<u32>; 2];

fn read_usual(mut header: Numbers) -> Option<Usual> {
    let flags = header.short()?;
    header.skip(4)?;
    // The place of the data, and a number that is always the same.
    header.skip(if flags & 1 == 0 { 0 } else { 8 })?;
    header.skip(if flags & 2 == 0 { 0 } else { 4 })?;
    let mut usual = [None; 2];
    for (flag, number) in [8, 0x10].into_iter().zip(&mut usual) {
        if flags & flag != 0 {
            *number = Some(header.short()?);
        }
    }
    Some(usual)
}

/// Reads the pictures that come one after the other from a place in the part.
fn read_run(
    mut run: Numbers,
    [length, size]: Usual,
    start: usize,
    mut time: u64,
    end: usize,
    samples: &mut Vec<Sample>,
) -> Option<()> {
    let flags = run.short()?;
    let count = run.short()?;
    let has = |flag: u32| flags & flag != 0;
    // Without this, nobody knows where they are.
    if !has(1) {
        return None;
    }
    let mut at = start.checked_add(usize::try_from(run.short()?).ok()?)?;
    run.skip(if has(4) { 4 } else { 0 })?;
    for _ in 0..count {
        let length = if has(0x100) { run.short() } else { length };
        let size = if has(0x200) { run.short() } else { size };
        let next = at.checked_add(usize::try_from(size?).ok()?)?;
        run.skip(if has(0x400) { 4 } else { 0 })?;
        run.skip(if has(0x800) { 4 } else { 0 })?;
        if next == at || next > end || samples.len() == MOST {
            return None;
        }
        samples.push(Sample {
            place: at..next,
            time,
        });
        at = next;
        time = time.checked_add(length?.into())?;
    }
    Some(())
}

/// How many bytes the size and the name of a box have.
const HEAD: usize = 8;

/// The boxes in this place, with their names and what is in them. The last one can go on after the
/// end of the data.
fn boxes(data: &[u8], place: Range<usize>) -> impl Iterator<Item = ([u8; 4], Range<usize>)> {
    let mut at = place.start;
    std::iter::from_fn(move || {
        let mut head = Numbers(data.get(at..place.end)?);
        let size = usize::try_from(head.short()?).ok()?;
        let name = head.take()?;
        // Smaller numbers mean something else, for files that are larger than those of a song.
        let end = at.checked_add(size.max(HEAD))?;
        let found = (name, at + HEAD..end);
        at = end;
        Some(found)
    })
}

/// Reads one number after the other.
struct Numbers<'a>(&'a [u8]);

impl Numbers<'_> {
    fn take<const SIZE: usize>(&mut self) -> Option<[u8; SIZE]> {
        let (first, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*first)
    }

    fn skip(&mut self, count: usize) -> Option<()> {
        self.0 = self.0.get(count..)?;
        Some(())
    }

    fn short(&mut self) -> Option<u32> {
        self.take().map(u32::from_be_bytes)
    }

    /// The version at the start of many boxes. Later ones have longer numbers.
    fn version(&mut self) -> Option<u32> {
        Some(self.short()? >> 24)
    }

    fn any(&mut self, is_wide: bool) -> Option<u64> {
        if is_wide {
            self.take().map(u64::from_be_bytes)
        } else {
            self.short().map(u64::from)
        }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    /// Four parts of a second, each with twelve pictures.
    const STEPS: &[u8] = include_bytes!("../../tests/video/steps.mp4");

    /// A box with these numbers in it.
    fn boxed(name: &[u8; 4], numbers: &[u32]) -> Vec<u8> {
        let numbers: Vec<_> = numbers.iter().flat_map(|one| one.to_be_bytes()).collect();
        around(name, &[numbers])
    }

    fn around(name: &[u8; 4], inner: &[Vec<u8>]) -> Vec<u8> {
        let inner = inner.concat();
        let size = u32::try_from(HEAD + inner.len()).unwrap();
        [&size.to_be_bytes(), name.as_slice(), &inner].concat()
    }

    fn read_part(data: &[u8], part: Part) -> Vec<Sample> {
        let start = usize::try_from(part.start).unwrap();
        let size = usize::try_from(part.size).unwrap();
        samples(&data[start..start + size]).unwrap()
    }

    #[test]
    fn a_file_has_parts_with_pictures() {
        let index = Index::read(STEPS).unwrap();
        let second = u64::from(index.scale);
        assert_eq!(index.scale, 12_288);
        let parts: Vec<_> = (0..4).map(|number| index.part(number).unwrap()).collect();
        assert_eq!(index.part(4), None);
        for (number, part) in parts.iter().enumerate() {
            assert_eq!(part.time, second * number as u64);
            let samples = read_part(STEPS, *part);
            assert_eq!(samples.len(), 12);
            for (count, sample) in samples.iter().enumerate() {
                assert_eq!(sample.time, part.time + second / 12 * count as u64);
            }
            let after = samples.iter().skip(1).map(|sample| sample.place.start);
            assert!(after.eq(samples[..11].iter().map(|sample| sample.place.end)));
            assert_eq!(samples[11].place.end as u64, part.size);
        }
        let after = parts.iter().skip(1).map(|part| part.start);
        assert!(after.eq(parts[..3].iter().map(|part| part.start + part.size)));
        for (time, number) in [
            (0, 0),
            (second - 1, 0),
            (second, 1),
            (3 * second, 3),
            (u64::MAX, 3),
        ] {
            assert_eq!(index.at(time), number, "{time}");
        }
    }

    /// The list of the parts of a file, with what comes before and after it.
    fn list(numbers: &[u32]) -> Option<Index> {
        let boxes = [boxed(b"moov", &[1, 2]), boxed(b"sidx", numbers), vec![0; 9]];
        Index::read(&boxes.concat())
    }

    #[test]
    fn a_list_can_have_short_and_long_numbers() {
        // The parts begin after both boxes, and so many bytes later.
        let first = 16 + 8 + 48;
        let part = |start: u64, size, time| Part { start, size, time };
        let short = [0, 7, 1000, 50, 5, 2, 300, 2000, 0, 400, 3000, 0];
        let expected = Index {
            scale: 1000,
            parts: vec![part(first + 5, 300, 50), part(first + 5 + 300, 400, 2050)],
        };
        assert_eq!(list(&short), Some(expected));
        let long = [1 << 24, 7, 1000, 1, 50, 2, 5, 1, 300, 2000, 0];
        let first = (2 << 32) + 5 + 16 + 8 + 44;
        let expected = Index {
            scale: 1000,
            parts: vec![part(first, 300, (1 << 32) + 50)],
        };
        assert_eq!(list(&long), Some(expected));
        // The number of parts is only the second half.
        let mut more = short;
        more[5] |= 1 << 16;
        assert_eq!(list(&more), list(&short));
        // Without a unit or a part, there are no times.
        let mut large = short;
        large[6] = LARGEST;
        assert!(list(&large).is_some());
        for (place, value) in [(2, 0), (5, 0), (5, 3), (6, LARGEST + 1), (6, 1 << 31)] {
            let mut strange = short;
            strange[place] = value;
            assert_eq!(list(&strange), None, "{place}");
        }
        assert_eq!(list(&short[..11]), None);
        let mut late = long;
        (late[5], late[6]) = (u32::MAX, u32::MAX);
        assert_eq!(list(&late), None);
        let mut late = long;
        (late[3], late[4]) = (u32::MAX, u32::MAX);
        assert_eq!(list(&late), None);
        assert_eq!(Index::read(&boxed(b"moov", &[])), None);
    }

    /// The pictures of a part with these numbers about them, and 100 bytes for the pictures.
    fn run(header: &[u32], time: &[u32], run: &[u32]) -> Option<Vec<(Range<usize>, u64)>> {
        let traf = around(
            b"traf",
            &[
                boxed(b"tfhd", header),
                boxed(b"tfdt", time),
                boxed(b"trun", run),
            ],
        );
        let moof = around(b"moof", &[boxed(b"mfhd", &[0, 1]), traf]);
        let part = [boxed(b"free", &[1]), moof, vec![0; 100]].concat();
        let samples = samples(&part)?.into_iter();
        Some(samples.map(|sample| (sample.place, sample.time)).collect())
    }

    #[test]
    fn a_part_can_say_many_things_about_its_pictures() {
        // They are 50 bytes after the start of the box, which is after another one with 12.
        let two = [0x201, 2, 50, 10, 20];
        let first = |length: u64| Some(vec![(62..72, 9), (72..92, 9 + length)]);
        for header in [
            &[8, 1, 30][..],
            &[9, 1, 5, 6, 30],
            &[0xa, 1, 7, 30],
            &[0xb, 1, 5, 6, 7, 30],
            &[0x18, 1, 30, 99],
        ] {
            assert_eq!(run(header, &[0, 9], &two), first(30), "{header:?}");
        }
        // They can have the same size too.
        let same = Some(vec![(62..77, 9), (77..92, 39)]);
        assert_eq!(run(&[0x18, 1, 30, 15], &[0, 9], &[1, 2, 50]), same);
        assert_eq!(run(&[0x10, 1, 15], &[0, 9], &[0x101, 2, 50, 30, 30]), same);
        for header in [&[0, 1][..], &[8, 1], &[0x10, 1, 30]] {
            assert_eq!(run(header, &[0, 9], &two), None, "{header:?}");
        }
        let late = run(&[8, 1, 30], &[1 << 24, 1, 9], &two).unwrap();
        assert_eq!(late[0].1, (1 << 32) + 9);
        // Each picture can have a length and other numbers, and the first one has its own.
        for (flags, numbers) in [
            (0x301, &[40, 10, 41, 20][..]),
            (0x305, &[99, 40, 10, 41, 20]),
            (0x701, &[40, 10, 99, 41, 20, 99]),
            (0xb01, &[40, 10, 99, 41, 20, 99]),
            (0xf05, &[99, 40, 10, 99, 99, 41, 20, 99, 99]),
        ] {
            let numbers = [&[flags, 2, 50], numbers].concat();
            assert_eq!(run(&[8, 1, 30], &[0, 9], &numbers), first(40), "{flags:x}");
        }
        // Without the sizes or the place, nobody knows where they are.
        assert_eq!(run(&[8, 1, 30], &[0, 9], &[0x200, 1, 10]), None);
        assert_eq!(run(&[8, 1, 30], &[0, 9], &[1, 1, 50]), None);
    }

    #[test]
    fn a_picture_is_inside_of_its_part() {
        // The part ends 100 bytes after the boxes.
        let moof = 8 + 16 + 8 + 20 + 16 + 24;
        let place = |start| run(&[8, 1, 30], &[0, 9], &[0x201, 1, start, 10]);
        assert_eq!(place(moof + 90).unwrap()[0].0.len(), 10);
        assert_eq!(place(moof + 91), None);
        assert_eq!(place(u32::MAX), None);
        // A time can be too late.
        let late = [1 << 24, u32::MAX, u32::MAX];
        assert_eq!(run(&[8, 1, 30], &late, &[0x201, 1, 50, 10]), None);
        // Without any bytes, there could be billions of them.
        assert_eq!(run(&[0x18, 1, 30, 0], &[0, 9], &[1, 2, 50]), None);
        // It has no pictures, or no list of them.
        assert_eq!(run(&[8, 1, 30], &[0, 9], &[0x201, 0, 50]), None);
        assert_eq!(samples(&[0; 100]), None);
        assert_eq!(samples(&around(b"moof", &[])), None);
    }

    /// Someone can list the same bytes again and again.
    #[test]
    fn a_small_part_has_no_billions_of_pictures() {
        let count = |numbers: &[u32]| {
            let moofs = numbers.iter().map(|count| {
                let traf = [
                    boxed(b"tfhd", &[0x18, 1, 30, 1]),
                    boxed(b"tfdt", &[0, 9]),
                    boxed(b"trun", &[1, *count, 0]),
                ];
                around(b"moof", &[around(b"traf", &traf)])
            });
            let moofs = moofs.collect::<Vec<_>>().concat();
            let samples = samples(&[moofs, vec![0; MOST + 1]].concat())?;
            Some(samples.len())
        };
        let half = u32::try_from(MOST / 2).unwrap();
        assert_eq!(count(&[half, half]), Some(MOST));
        assert_eq!(count(&[2 * half + 1]), None);
        assert_eq!(count(&[half, half, 1]), None);
    }

    /// The network can send anything.
    #[test]
    fn a_broken_file_is_no_danger() {
        let index = Index::read(STEPS).unwrap();
        let part = index.part(1).unwrap();
        let start = usize::try_from(part.start).unwrap();
        let end = start + usize::try_from(part.size).unwrap();
        for place in 0..end {
            for value in [0, 1, 0x7f, 0x80, 0xff] {
                let mut broken = STEPS[..end].to_vec();
                broken[place] = value;
                if let Some(index) = Index::read(&broken) {
                    assert!(index.part(index.at(20_000)).is_some());
                }
                let part = &broken[start..];
                for sample in samples(part).unwrap_or_default() {
                    assert!(sample.place.start <= sample.place.end);
                    assert!(sample.place.end <= part.len());
                }
            }
            samples(&STEPS[start..place.max(start)]);
            Index::read(&STEPS[..place]);
        }
    }
}
