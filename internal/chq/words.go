package chq

import "strconv"

// A word is letters, marks and digits of any script; everything else ends it.
// hasToken of ClickHouse ends a word only at a character of ASCII, so a text is put into another form first, in which
// everything that ends a word is of ASCII. The words of a search are put into the same form by the same expression.

// signs are the characters outside ASCII that end a word, as a regular expression in a literal of SQL: what is no
// letter, mark or digit, and two kinds of marks that go with signs, the forms of emoji and what encloses a character.
const signs = `[^\\x00-\\x7F\\p{L}\\p{M}\\p{Nd}]|[\\x{FE00}-\\x{FE0F}\\x{20D0}-\\x{20FF}]`

// ends is every character that ends a word, in a text as it was written. The two joiners of letters do not.
const ends = `[^\\p{L}\\p{M}\\p{Nd}\\x{200C}\\x{200D}]|[\\x{FE00}-\\x{FE0F}\\x{20D0}-\\x{20FF}]`

// plain is the form in which words are compared: letters and their marks composed (NFC), no joiners inside a word, a
// space for every sign, lower case, and one form of the Greek sigma, whose case depends on its place. The index
// ix_text is on this expression, so a change here needs a migration that makes the index again.
func plain(text string) string {
	return `replaceAll(lowerUTF8(replaceRegexpAll(replaceAll(replaceAll(normalizeUTF8NFC(toValidUTF8(` + text +
		`)), '\xE2\x80\x8C', ''), '\xE2\x80\x8D', ''), '(` + signs + `)+', ' ')), 'ς', 'σ')`
}

// word is the place of a word in a statement.
func word(n int) string {
	return "(SELECT " + plain("word") + " FROM words WHERE n = " + strconv.Itoa(n) + ")"
}

// around gives 80 characters of a text from 40 before the first place where it has the first word as a word. The text
// is cut at the characters that end words, one at a time, so the lengths of the parts before the word give its place.
func around(text string) string {
	parts := "splitByRegexp('" + ends + "', toValidUTF8(" + text + "))"
	return "substringUTF8(toValidUTF8(" + text + "), greatest(toInt64(arraySum(arrayMap(p -> lengthUTF8(p) + 1, arraySlice(" + parts +
		", 1, greatest(indexOf(arrayMap(p -> " + plain("p") + ", " + parts + "), " + word(0) + "), 1) - 1)))) - 39, 1), 80)"
}
