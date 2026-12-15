// Web shells: a script that runs whatever a request sends it. Uploaded to a
// store whose files are later served by a web server, it gives an attacker
// control of that server.
rule PHP_Webshell_Eval_Request
{
    meta:
        description = "PHP that evaluates request input (a web shell)"
        severity = "high"
    strings:
        $php = "<?php" nocase
        $eval_req = /(eval|assert|system|shell_exec|passthru|exec|popen)\s*\(\s*\$_(GET|POST|REQUEST|COOKIE)/ nocase
        $eval_b64 = /eval\s*\(\s*(base64_decode|gzinflate|str_rot13)\s*\(/ nocase
    condition:
        $php and ($eval_req or $eval_b64)
}

rule JSP_Webshell_Runtime_Exec
{
    meta:
        description = "JSP that runs a command taken from the request (a web shell)"
        severity = "high"
    strings:
        $exec = /Runtime\.getRuntime\(\)\.exec\(\s*request\.getParameter/
    condition:
        $exec
}
