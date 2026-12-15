// The EICAR test file: harmless, and detected by every antivirus on purpose,
// so a scanner can be tested without real malware. Matched in two halves, so
// this rule file is not itself an EICAR file.
rule EICAR_Test_File
{
    meta:
        description = "EICAR antivirus test file"
        severity = "test"
    strings:
        $head = "X5O!P%@AP[4\\PZX54(P^)7CC)7}$EICAR"
        $tail = "-STANDARD-ANTIVIRUS-TEST-FILE!$H+H*"
    condition:
        $head and $tail
}
