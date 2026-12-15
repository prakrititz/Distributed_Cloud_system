// Download-and-run one-liners: the first stage of most script-based attacks,
// fetching the real payload from the internet and running it in memory.
rule PowerShell_Download_Cradle
{
    meta:
        description = "PowerShell that downloads code and runs it"
        severity = "high"
    strings:
        $iex = /(IEX|Invoke-Expression)\s*\(?\s*\(?\s*New-Object\s+(System\.)?Net\.WebClient\)?\s*\.\s*Download(String|Data)/ nocase
        $iwr = /(IEX|Invoke-Expression)\s*\(?\s*(iwr|Invoke-WebRequest|irm|Invoke-RestMethod)\s/ nocase
    condition:
        any of them
}
