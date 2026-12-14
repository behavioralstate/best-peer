#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Link {
    pub link_mbps: Option<u64>,
}

pub fn link_mbps() -> Option<u64> {
    let routes = std::fs::read_to_string("/proc/net/route").ok()?;
    let interface = default_interface(&routes)?;
    let speed = std::fs::read_to_string(format!("/sys/class/net/{interface}/speed")).ok()?;
    interface_speed(&speed)
}

pub fn interface_speed(text: &str) -> Option<u64> {
    text.trim().parse::<i64>().ok().filter(|s| *s > 0).map(|s| s as u64)
}

pub fn default_interface(routes: &str) -> Option<&str> {
    routes.lines().skip(1).find_map(|line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        match fields.as_slice() {
            [interface, "00000000", _, _, _, _, _, "00000000", ..] if interface_name(interface) => Some(*interface),
            _ => None,
        }
    })
}

fn interface_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '@'))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROUTES: &str = "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n\
docker0\t000011AC\t00000000\t0001\t0\t0\t0\t0000FFFF\t0\t0\t0\n\
enp5s0\t00000000\t0100A8C0\t0003\t0\t0\t100\t00000000\t0\t0\t0\n";

    #[test]
    fn the_default_route_names_the_interface_the_node_reaches_the_platform_by() {
        assert_eq!(default_interface(ROUTES), Some("enp5s0"));
        assert_eq!(default_interface("Iface\tDestination\n"), None);
        assert_eq!(
            default_interface("h\nevil/../x\t00000000\t0\t0\t0\t0\t0\t00000000\n"),
            None,
            "an interface is a name, never a path"
        );
        assert_eq!(default_interface("h\n..\t00000000\t0\t0\t0\t0\t0\t00000000\n"), None);
    }

    #[test]
    fn an_interface_that_does_not_know_its_speed_has_none() {
        assert_eq!(interface_speed("1000\n"), Some(1000));
        assert_eq!(interface_speed("25000"), Some(25000));
        assert_eq!(interface_speed("-1\n"), None);
        assert_eq!(interface_speed("0\n"), None);
        assert_eq!(interface_speed(""), None);
        assert_eq!(interface_speed("unknown"), None);
    }
}
