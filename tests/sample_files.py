"""Small fake CER files with the SAME header style as the real ones (checked Oct 2026)."""

SOLAR_INSTALLS = (
    "Small Unit Installation Postcode,Historic Total Installation Quantity (2001 - 2010),"
    "Jan 2011 - Installation Quantity,Feb 2011 - Installation Quantity,Jan 2024 - Installation Quantity,"
    "Total Installation Quantity\n"
    "0000,4,0,0,0,4\n"
    "0800,10,2,3,5,20\n"
    "2000,1,4,0,7,12\n"
    "2600,0,1,1,1,3\n"
)

SOLAR_CAPACITY = (
    "Small Unit Installation Postcode,Historic Total Rated Power Output In kW (2001 - 2010),"
    "Jan 2011 - Rated Power Output in kW,Feb 2011 - Rated Power Output in kW,Total Rated Power Output In kW\n"
    "0800,4.460,1.500,0.000,5.960\n"
    "3000,0.000,6.600,13.200,19.800\n"
)

# Battery file: different postcode header, no Historic column, starts Jul 2025.
BATTERY_INSTALLS = (
    "Small unit postcode,Jul 2025 - Installation Quantity,Aug 2025 - Installation Quantity,"
    "Total Installation Quantity\n"
    "0800,0,0,0\n"
    "4000,2,3,5\n"
    "6000,1,,1\n"
)
