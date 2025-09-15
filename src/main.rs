const MAX_SUBDEVICES: usize = 128;
const MAX_PDU_DATA: usize = ethercrab::PduStorage::element_size(1100);

const MAX_FRAMES: usize = 64;
const PDI_LEN: usize = 64;

static PDU_STORAGE: ethercrab::PduStorage<MAX_FRAMES, MAX_PDU_DATA> = ethercrab::PduStorage::new();

const WRITE_MASK: u64 = 1 << 63;
const TIMEOUT_MASK: u64 = 1 << 62;
const TIMEOUT_CLEAR_MASK: u64 = WRITE_MASK | TIMEOUT_MASK;

use std::collections::BTreeMap;

use ethercrab::MainDevice;
use ethercrab::std::RawSocketDesc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (tx, mut rx, pdu_loop) = PDU_STORAGE.try_split().expect("cannot split pdu");

    let mut maindevice = MainDevice::new(pdu_loop, ethercrab::Timeouts::default(), ethercrab::MainDeviceConfig {
        dc_static_sync_iterations: 1000,
        ..Default::default()
    });

    let mut ring = io_uring::IoUring::new(64)?;


    let mut probe = io_uring::register::Probe::new();
    ring.submitter().register_probe(&mut probe)?;

    use io_uring::{opcode, types};

    if !probe.is_supported(opcode::RecvMulti::CODE) || !probe.is_supported(opcode::Write::CODE) {
        panic!("readmulti/write opcodes are not supported");
    }

    let mut sock = RawSocketDesc::new("enxf8edfcadd5c6")?;
    //let mut sock = RawSocketDesc::new("enxf8e43bcd2609")?;
    let mtu = sock.interface_mtu()?;

    let mtu = mtu + 18;
    const ENTRIES: usize = 256;

    let mut tx_bufs = BTreeMap::new();

    let mut high_water_mark = 0;

    let mut idx = 0;

    let mut rx_bufs = io_uring_buf_ring::BufRing::new(ENTRIES as _, mtu as _, idx)?.register(&ring.submitter()).map_err(|(err, _)| err)?.init();

    use std::os::fd::AsRawFd;
    let rx_multi_entry = opcode::RecvMulti::new(types::Fd(sock.as_raw_fd()), rx_bufs.bgid()).build();

    while unsafe { ring.submission().push(&rx_multi_entry).is_err() } {
        ring.submit().expect("could not submit ops");
    }
    ring.submit();


    let retries = 5;

    //TODO: update to actual timeout duration.
    let timeout = Timespec::new().sec(1);

    let mut state = InitState::<16, UserState>::new();
    state.start(&maindevice, retries, &timeout, &mut tx_bufs, &sock, &mut ring);

    let mut pdi_offset = ethercrab::PdiOffset::default();

    let config = PdoConfig::new(
        // inputs
        [
            PdoMapping::new(
                0x1A00,
                const {
                    &[
                        // status word
                        PdoObject::new::<u16>(0x6041, 0),
                        // actual position
                        PdoObject::new::<u32>(0x6064, 0),
                        // actual velocity
                        PdoObject::new::<u32>(0x606C, 0),
                        // actual torque
                        PdoObject::new::<u16>(0x6077, 0),
                    ]
                },
            ),
        ],
        [
            // outputs
            PdoMapping::new(
                0x1600, 
                const {
                    &[
                        // control word
                        PdoObject::new::<u16>(0x6040, 0),
                        // target velocity
                        PdoObject::new::<u32>(0x60FF, 0),
                        // op mode
                        PdoObject::new::<u8>(0x6060, 0),
                        // padding
                        PdoObject::new::<u8>(0, 0),
                    ]
                }
            ),
        ], 
    );

    loop {
        let cqueue_entry = ring.completion().next();
        if let Some(entry) = cqueue_entry {
            let udata = entry.user_data();
            if udata & TIMEOUT_CLEAR_MASK == TIMEOUT_CLEAR_MASK {
                let key = udata & 0xFFFFFF;
                let res = tx_bufs.remove(&key).expect("could not get received entry");

                if let Some((header, pdu)) = res.received {
                    state.update(pdu, header, &mut maindevice, retries, &timeout, &mut tx_bufs, &sock, &mut ring, res.configured_addr, res.identifier, &mut pdi_offset, |dev| &config, |maindev, subdev, state, received, entries, ring, index, identifier| {
                        state.update(received, maindev, retries, &timeout, entries, &sock, ring, subdev, index, identifier);
                        Ok(())
                    });
                } else {
                    println!("actually timed out");
                }
                continue;
            } else if udata & WRITE_MASK == WRITE_MASK {
                continue;
            } else if udata & TIMEOUT_MASK == TIMEOUT_MASK {
                if !matches!(-entry.result(), libc::ECANCELED) {
                    let key = entry.user_data() & 0xFFFFFF;

                    let Some(entry) = tx_bufs.get_mut(&key) else {
                        println!("could not find entry :(");
                        continue;
                    };

                    println!("timeout");

                    if entry.retries_remaining == 0 {
                        let timeout_clear = io_uring::opcode::TimeoutRemove::new(key | TIMEOUT_MASK).build().user_data(key | TIMEOUT_CLEAR_MASK);

                        while unsafe { ring.submission().push(&timeout_clear).is_err() } {
                            ring.submit().expect("could not submit ops");
                        }
                        ring.submit().unwrap();
                    } else {
                        while unsafe { ring.submission().push(entry.entry()).is_err() } {
                            ring.submit().expect("could not submit ops");
                        }
                        ring.submit().unwrap();
                        entry.retries_remaining -= 1;
                    }
                }
                continue;
            }

            let Ok(Some(id)) = rx_bufs.buffer_id_from_cqe(&entry) else {
                continue;
            };

            let buf = id.buffer();

            let frame_idx = buf.get(0x11).unwrap();

            let Some(recv_frame) = rx.receive_frame_io_uring(buf).unwrap() else {
                continue;
            };

            let frame: ethercrab::received_frame::ReceivedFrame = recv_frame.into();

            for (idx, res) in frame.into_pdu_iter_with_headers().enumerate() {
                let Ok((pdu, header)) = res else {
                    continue;
                };
                let rx_idx = (idx, header).idx();
 
                if let Some(entry) = tx_bufs.get_mut(&rx_idx) {
                    entry.received = Some((header, pdu));

                    let timeout_clear = io_uring::opcode::TimeoutRemove::new(rx_idx | TIMEOUT_MASK).build().user_data(rx_idx | TIMEOUT_CLEAR_MASK);

                    while unsafe { ring.submission().push(&timeout_clear).is_err() } {
                        ring.submit().expect("could not submit ops");
                    }

                    ring.submit().unwrap();
                }
            }
        }
    }

    Ok(())
}

#[derive(Default)]
enum UserState {
    #[default]
    Idle,
    // get the inital status word

    Test(u32),
    Init(UserControlInit),
    Control(UserControl),
    Other(()),
}

struct UserControl {
    step: u32,
    state: UserControlState,
    res: Option<(u16, CVP)>,
    opmode: u16,
}

// TODO: implement these.
// - will be similar to the normal UserControl except it only runs once, and used to check whether
// writing is acutlly happening
struct UserControlInit {
    operation_mode: u16,
    initial: Option<(u16, CVP)>,
    state: UserControlInitState,
}

impl UserControlInit {
    fn new(subdev: &SubDevice, operation_mode: u16) -> Self {
        Self {
            state: UserControlInitState::GetCVP(GetCVP::new(subdev)),
            initial: None,
            operation_mode,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, subdev: &mut SubDevice, idx: u16) {
        match &mut self.state {
            UserControlInitState::GetCVP(get_cvp) => get_cvp.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx),
            _ => unreachable!(),
        }
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, subdev: &mut SubDevice, idx: u16, identifier: Option<u8>) -> bool {
        match &mut self.state {
            UserControlInitState::GetCVP(get_cvp) => {
                if let Some((status, cvp)) = get_cvp.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx, identifier) {
                    if status & 0x08 == 0x08 {
                        println!("Error, checking error");
                        let mut err = SdoRead::new(subdev.mailbox_counter(), 0x603F, 0);

                        err.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);

                        self.state = UserControlInitState::GetErr(err);
                    } else {
                        let mut ctrl = SdoWrite::new(subdev, 0x6040, 0, 0x0000);
                        ctrl.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                        self.state = UserControlInitState::ControlWord(ctrl);
                    }

                    self.initial = Some((status, cvp));
                }
            }
            // only if there is an error in the status word
            UserControlInitState::GetErr(err) => {
                if let Some(e) = err.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    todo!("{:02x}", e);
                }
            }
            UserControlInitState::ControlWord(ctrl) => {
                if let Some(_) = ctrl.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    let mut mode = SdoWrite::new(subdev, 0x6060, 0, self.operation_mode);
                    mode.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                    self.state = UserControlInitState::ModeOfOperation(mode);
                }
            }
            UserControlInitState::ModeOfOperation(mode) => {
                if let Some(_) = mode.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    let mut config = SdoWrite::new(subdev, 0x6080, 0, 5000);
                    config.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                    self.state = UserControlInitState::MaxVelocity(config);
                }
            }
            UserControlInitState::MaxVelocity(config) => {
                if let Some(_) = config.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    let mut config = SdoWrite::new(subdev, 0x60C5, 0, 5000);
                    config.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                    self.state = UserControlInitState::MaxAcceleration(config);
                }
            }
            UserControlInitState::MaxAcceleration(config) => {
                if let Some(_) = config.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    let mut config = SdoWrite::new(subdev, 0x6085, 0, 10000);
                    config.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                    self.state = UserControlInitState::QuickStopDecel(config);
                }
            }
            UserControlInitState::QuickStopDecel(config) => {
                if let Some(_) = config.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    let mut config = SdoWrite::new(subdev, 0x6084, 0, 5000);
                    config.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                    self.state = UserControlInitState::ProfileDecel(config);
                }
            }
            UserControlInitState::ProfileDecel(config) => {
                if let Some(_) = config.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    let mut opmode = SdoRead::new(subdev.mailbox_counter(), 0x6061, 0);
                    opmode.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                    self.state = UserControlInitState::CheckOperationMode(opmode);
                }
            }
            UserControlInitState::CheckOperationMode(opmode) => {
                if let Some(mode) = opmode.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    println!("mode: {mode:?}");
                    return true;
                }
            }
        }
        false
    }
}

enum UserControlInitState {
    GetCVP(GetCVP),
    GetErr(SdoRead<u16>),
    ControlWord(SdoWrite<u16>),
    ModeOfOperation(SdoWrite<u16>),
    // | operation mode related parameters
    MaxVelocity(SdoWrite<u32>),
    MaxAcceleration(SdoWrite<u32>),
    QuickStopDecel(SdoWrite<u32>),
    ProfileDecel(SdoWrite<u32>),
    // |
    CheckOperationMode(SdoRead<u8>),
}

enum UserControlState {
    GetCVP(GetCVP),
    ControlWord(SdoWrite<u16>),
    ModeOfOperation(SdoWrite<u16>),
    TargetVelocity(SdoWrite<u32>)
}

impl UserControl {
    fn new(subdev: &SubDevice, opmode: u16) -> Self {
        Self {
            state: UserControlState::GetCVP(GetCVP::new(subdev)),
            step: 0,
            res: None,
            opmode,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, subdev: &mut SubDevice, idx: u16) {
        match &mut self.state {
            UserControlState::GetCVP(get_cvp) => get_cvp.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx),
            _ => unreachable!(),
        }
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, subdev: &mut SubDevice, idx: u16, identifier: Option<u8>) -> bool {
        match &mut self.state {
            UserControlState::GetCVP(get_cvp) => {
                if let Some((status, cvp)) = get_cvp.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx, identifier) {

                    println!("step {}: (0x{:02x?}, {:?})", self.step, status, cvp);
                    //println!("step {}: {res:?}", self.step);

                    self.res = Some((status, cvp));

                    // from observation it looks like the txpdo mapping is incorrect
                    // - TODO: look into above

                    let word = if self.step < 250 {
                        0x0080
                    } else if self.step < 500 {
                        0x0006
                    } else if self.step < 750 {
                        0x0007
                    } else {
                        0x000F
                    };

                    println!("control word: {word:02x}");

                    let mut ctrl = SdoWrite::new(subdev, 0x6040, 0, word);
                    ctrl.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                    self.state = UserControlState::ControlWord(ctrl);
                }
            }
            UserControlState::ControlWord(ctrl) => {
                if let Some(_) = ctrl.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    let mut mode = SdoWrite::new(subdev, 0x6060, 0, self.opmode);
                    mode.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                    self.state = UserControlState::ModeOfOperation(mode);
                }
            }
            UserControlState::ModeOfOperation(mode) => {
                if let Some(_) = mode.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    let vel = 0;

                    let mut set_vel = SdoWrite::new(subdev, 0x60FF, 0, vel);
                    set_vel.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx);
                    self.state = UserControlState::TargetVelocity(set_vel);
                }
            }
            UserControlState::TargetVelocity(set_vel) => {
                if let Some(_) = set_vel.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    return true;
                }
            }
            _ => todo!(),
        }
        false
    }

    fn reset(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, subdev: &mut SubDevice, idx: u16) {
        self.step += 1;
        self.state = UserControlState::GetCVP(GetCVP::new(subdev));
        self.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx)
    }
}

#[derive(Copy, Clone, ethercrab_wire::EtherCrabWireRead)]
#[wire(bytes = 12)]
struct RecvObj {
    #[wire(bytes = 2)]
    status: u16,
    #[wire(bytes = 4)]
    position: i32,
    #[wire(bytes = 4)]
    velocity: i32,
    #[wire(bytes = 2)]
    torque: i16,
}

#[derive(Copy, Clone, ethercrab_wire::EtherCrabWireWrite)]
#[wire(bytes = 8)]
struct WriteObj {
    #[wire(bytes = 2)]
    control: u16,
    #[wire(bytes = 4)]
    target_velocity: i32,
    #[wire(bytes = 1)]
    opmode: u8,
    #[wire(bytes = 1)]
    padding: u8,
}

impl WriteObj {
    fn new(control: u16, target_velocity: i32, opmode: u8) -> Self {
        Self {
            control,
            target_velocity,
            opmode,
            padding: 0,
        }
    }
}


impl core::fmt::Debug for RecvObj {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {

        let cvp = CVP {
            position: self.position,
            velocity: self.velocity,
            torque: self.torque,
        };

        write!(f, "(0x{:02x}, {cvp:?})", self.status)
    }
}


impl UserState {
    fn update(&mut self, received: Option<(ReceivedPdu<'_>, PduHeader)>, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, subdev: &mut SubDevice, idx: u16, identifier: Option<u8>) {
        let configured_addr = subdev.configured_address();
        match self {
            Self::Idle => {
                /*
                let mut get_cvp = GetCVP::new(subdev);

                get_cvp.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx);
                *self = Self::Init(get_cvp);
                */

                println!("attempting to start rx/tx");

                let mut buf = [0; 20];
                use ethercrab::EtherCrabWireWrite;
                let mut write_obj = WriteObj::new(0x0080, 0, 9);
                write_obj.pack_to_slice(&mut buf[12..]).unwrap();

                println!("send: {buf:?}");

                

                // lmao no way thats all it is
                let (frame, handle) = unsafe { maindevice.prep_rx_tx(0, &buf).unwrap().unwrap() };
                setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), None);

                *self = Self::Test(0);

                // TODO: bring this back once testing tx/rx loop
                /*
                let mut ctrl = UserControlInit::new(subdev, 9);
                ctrl.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx);

                *self = Self::Init(ctrl);
                */
            }
            Self::Test(step) => {
                if *step < 10000 {
                    *step += 1;
                }
                let (received, header) = received.unwrap();

                use ethercrab::EtherCrabWireRead;
                let recv = RecvObj::unpack_from_slice(&*received).unwrap();

                println!("step {step} state: {:?}", recv);

                

                let step = *step;
                let (ctrl, velocity) = if step < 1000 {
                    (0x0080, 0)
                } else if step < 1500 {
                    (0x0006, 0)
                } else if step < 2000 {
                    (0x0007, 0)
                } else if step < 2500 {
                    (0x000F, 0)
                } else {
                    (0x000F, -25000)
                };

                let mut buf = [0; 20];
                use ethercrab::EtherCrabWireWrite;
                let mut write_obj = WriteObj::new(ctrl, velocity, 9);
                write_obj.pack_to_slice(&mut buf[12..]).unwrap();

                //println!("send: {buf:?}");

                

                // lmao no way thats all it is
                let (frame, handle) = unsafe { maindevice.prep_rx_tx(0, &buf).unwrap().unwrap() };
                setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), None);
            }
            Self::Init(ctrl) => {
                let (received, header) = received.unwrap();

                if ctrl.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx, identifier) {

                    let mut ctrl = UserControl::new(subdev, 9);
                    ctrl.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx);

                    *self = Self::Control(ctrl);



                    //ctrl.reset(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx);

                    /*
                    *ctrl = UserControl::new(subdev);
                    ctrl.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx);
                    */
                }
            }
            Self::Control(ctrl) => {
                let (received, header) = received.unwrap();

                if ctrl.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx, identifier) {
                    ctrl.reset(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx);
                }
            }
            /*
            Self::Init(get_cvp) => {
                let (received, header) = received.unwrap();
                if let Some(ret) = get_cvp.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx, identifier) {
                    *get_cvp = GetCVP::new(subdev);

                    get_cvp.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, subdev, idx);

                    println!("{ret:?}");

                    //panic!("got value: {ret:?}");
                }
            }
            */
            /*
            Self::Init(status) => {
                let (received, header) = received.unwrap();
                if let Some(status) = status.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), configured_addr, identifier, idx) {
                    todo!("{status:?}")
                }
            }
            */
            _ => todo!()
        }
    }
}

#[derive(Debug)]
struct CVP {
    position: i32,
    velocity: i32,
    torque: i16,
}

struct GetCVP {
    status: Option<u16>,
    position: Option<i32>,
    velocity: Option<i32>,
    torque: Option<i16>,
    state: CVPState,
}

#[derive(Debug, Copy, Clone, ethercrab_wire::EtherCrabWireRead)]
#[wire(bytes = 2)]
struct StatusWord {
    #[wire(bits = 1)]
    ready_to_switch_on: bool,
    #[wire(bits = 1)]
    switched_on: bool,
    #[wire(bits = 1)]
    operation_enabled: bool,
    #[wire(bits = 1)]
    fault: bool,
    #[wire(bits = 1)]
    voltage_enabled: bool,
    #[wire(bits = 1)]
    quick_stop: bool,
    #[wire(bits = 1)]
    switch_on_disabled: bool,
    #[wire(bits = 1)]
    warning: bool,
    #[wire(bits = 1)]
    manf_1: bool,
    #[wire(bits = 1)]
    remote: bool,
    #[wire(bits = 1)]
    op_specific_1: bool,
    #[wire(bits = 1)]
    internal_limit_active: bool,
    #[wire(bits = 1)]
    op_specific_2: bool,
    #[wire(bits = 1)]
    op_specific_3: bool,
    #[wire(bits = 1)]
    manf_2: bool,
    #[wire(bits = 1)]
    manf_3: bool,
}


enum CVPState {
    Status(SdoRead<u16>),
    Position(SdoRead<i32>),
    Velocity(SdoRead<i32>),
    Torque(SdoRead<i16>),
}

impl GetCVP {
    fn new(subdev: &SubDevice) -> Self {
        Self {
            status: None,
            position: None,
            velocity: None,
            torque: None,
            state: CVPState::Status(SdoRead::new(subdev.mailbox_counter(), 0x6041, 0))
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, subdev: &mut SubDevice, idx: u16) {
        match &mut self.state {
            CVPState::Status(stat) => {
                stat.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), None, idx)
            }
            _ => unreachable!(),
        }
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, subdev: &mut SubDevice, idx: u16, identifier: Option<u8>) -> Option<(u16, CVP)> {
        match &mut self.state {
            CVPState::Status(stat) => {
                if let Some(status) = stat.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    let s: u16 = status.into();
                    //println!("status: {status:?}");
                    self.status = Some(status);

                    let mut pos = SdoRead::new(subdev.mailbox_counter(), 0x6064, 0);
                    pos.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), None, idx);

                    self.state = CVPState::Position(pos);
                }
            }
            CVPState::Position(pos) => {
                if let Some(position) = pos.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    //println!("position: {position:?}");
                    self.position = Some(position);

                    let mut vel = SdoRead::new(subdev.mailbox_counter(), 0x606C, 0);
                    vel.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), None, idx);

                    self.state = CVPState::Velocity(vel);
                }
            }
            CVPState::Velocity(vel) => {
                if let Some(velocity) = vel.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    //println!("velocity: {velocity:?}");
                    self.velocity = Some(velocity);

                    let mut trq = SdoRead::new(subdev.mailbox_counter(), 0x6077, 0);
                    trq.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), None, idx);

                    self.state = CVPState::Torque(trq);
                }
            }
            CVPState::Torque(trq) => {
                if let Some(torque) = trq.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), identifier, idx) {
                    //println!("torque: {torque:?}");
                    self.torque = Some(torque);

                    let velocity = self.velocity.unwrap();
                    let position = self.position.unwrap();
                    let status = self.status.unwrap();


                    return Some((status, CVP {
                        position,
                        velocity,
                        torque,
                    }))
                }
            }
        }
        None
    }
}

use ethercrab::PduHeader;
use ethercrab::received_frame::ReceivedPdu;

struct TxBuf<'sto> {
    stored_entry: io_uring::squeue::Entry,
    buf: [u8; 1024],
    id: u64,
    retries_remaining: usize,
    received: Option<(PduHeader, ReceivedPdu<'sto>)>,
    configured_addr: Option<u16>,
    identifier: Option<u8>,
}

trait TxIndex {
    fn idx(&self) -> u64;
}

impl TxIndex for ethercrab::PduResponseHandle {
    fn idx(&self) -> u64 {
        u64::from(self.pdu_idx) | (u64::from(self.index_in_frame) << 8) | (u64::from(self.command_code) << 16)
    }
}

impl TxIndex for (usize, PduHeader) {
    fn idx(&self) -> u64 {
        let pdu_offset = self.0 as u64;
        u64::from(self.1.index) | (pdu_offset << 8) | (u64::from(self.1.command_code) << 16)
    }
}

impl TxBuf<'_> {
    fn new(idx: &impl TxIndex, retries: usize, configured_addr: Option<u16>, identifier: Option<u8>) -> Self {
        let id = idx.idx();
        Self {
            id,
            buf: [0; 1024],
            stored_entry: unsafe { core::mem::zeroed() },
            retries_remaining: retries,
            received: None,
            configured_addr,
            identifier,
        }
    }

    fn update(&mut self, bytes: &[u8], sock: &RawSocketDesc) -> &io_uring::squeue::Entry {
        self.buf.get_mut(0..bytes.len()).unwrap().copy_from_slice(bytes);

        use std::os::fd::AsRawFd;
        self.stored_entry = io_uring::opcode::Write::new(io_uring::types::Fd(sock.as_raw_fd()), self.buf.as_ptr(), bytes.len() as _).build().user_data(self.idx() | WRITE_MASK);

        &self.stored_entry
    }

    fn entry(&self) -> &io_uring::squeue::Entry {
        &self.stored_entry
    }

    fn idx(&self) -> u64 {
        self.id
    }
}

use io_uring::types::Timespec;

fn setup_timeout(tx_handle: &ethercrab::PduResponseHandle, ring: &mut io_uring::IoUring, duration: &Timespec) -> std::io::Result<()> {
    let idx = tx_handle.idx();

    let timeout = io_uring::opcode::Timeout::new(duration).flags(io_uring::types::TimeoutFlags::MULTISHOT).build().user_data(idx | TIMEOUT_MASK);

    while unsafe { ring.submission().push(&timeout).is_err() } {
        ring.submit().expect("could not submit ops");
    }
    ring.submit()?;
    Ok(())
}

use ethercrab::SubDevice;

enum InitState<'a, const MAX_SUBDEVICES: usize, T> {
    Idle,
    Start {
        device_count: Option<u16>,
        reset_count: u8,
    },
    ConfigureAddresses {
        subdevices: heapless::Deque<SubdevState, MAX_SUBDEVICES>,
        configured_count: u16,
    },
    SyncInit {
        subdevices: heapless::Deque<SubdevState, MAX_SUBDEVICES>,
    },
    ConfigureSubdevices {
        subdevices: heapless::Deque<SubdevState, MAX_SUBDEVICES>,
        configured_count: u16,
    },
    LatchDcReceive {
        subdevices: heapless::Deque<SubDevice, MAX_SUBDEVICES>,
    },
    LatchDcTimes {
        subdevices: heapless::Deque<SubDevice, MAX_SUBDEVICES>,
        dc_supported_devices: u16,
        dc_attr_count: u16,
    },
    ConfigureDc {
        subdevices: heapless::Deque<SubDevice, MAX_SUBDEVICES>,
        master_dc_device: Option<usize>,
        dc_supported_devices: u16,
        dc_attr_count: u16,
    },
    DcStaticSync {
        subdevices: heapless::Deque<SubDevice, MAX_SUBDEVICES>,
        master_dc_device: usize,
        remaining_iterations: u32,
    },
    PreOpTransition {
        subdevices: heapless::Deque<(SubDevice, InitPreOpTransitionState), MAX_SUBDEVICES>,
        transition_count: u16,
    },
    PreOp {
        subdevices: heapless::Deque<(SubDevice, PreOpConfigState<'a>), MAX_SUBDEVICES>,
        configured_count: u16,
    },
    SafeOp {
        subdevices: heapless::Deque<(SubDevice, Transition), MAX_SUBDEVICES>,
        op_count: u16,
    },
    Op {
        // might be good to have a generic type then have a callback Fn(&SubDev, &mut T, &[u8], Header) instead.
        // ^^ that way things can be chagned just by adjusting that type / the callback instead
        // of needing to dig around this code.
        // - T also needs to implement Default
        // TODO(tmr)
        //  - find what address it is to read the status word
        //  - do a small demo to see if it works
        subdevices: heapless::Deque<(SubDevice, T), MAX_SUBDEVICES>,
    }
}


impl <'a, const N: usize, T: Default> InitState<'a, N, T> {
    const MAX_CLEARS: u8 = 44;

    fn new() -> Self {
        Self::Idle
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring) {
        let (frame, handle) = maindevice.prep_count_subdevices().unwrap().unwrap();
        setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, None, None);

        maindevice.prep_reset_subdevices(|res| {
            let (frame, handle) = res.unwrap().unwrap();
            setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, None, None);
            Ok(())
        });

        *self = Self::Start {
            device_count: None,
            reset_count: 0,
        }
    }

    fn update<const I: usize, const O: usize>(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &mut MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, index: Option<u16>, identifier: Option<u8>, pdi_offset: &mut ethercrab::PdiOffset, mut config: impl FnMut(ethercrab::SubDeviceRef<'_, &mut ethercrab::SubDevice>) -> &'a PdoConfig<'a, I, O>, mut user_cb: impl FnMut(&mut MainDevice, &mut ethercrab::SubDevice, &mut T, Option<(ReceivedPdu<'_>, PduHeader)>, &mut BTreeMap<u64, TxBuf>, &mut io_uring::IoUring, u16, Option<u8>) -> std::io::Result<()>) {
        match self {
            Self::Start {
                device_count,
                reset_count,
            } => {
                match header.command_code {
                    7 => *device_count = Some(received.working_counter),
                    8 => *reset_count += 1,
                    _ => unreachable!(),
                }

                let subdevice_count = match (device_count, *reset_count) {
                    (Some(count), Self::MAX_CLEARS) => count,
                    _ => return,
                };

                // setup for subdevs should be in here as thats when the mapped addrs show up.

                let mut subdevices = heapless::Deque::new();

                maindevice.prep_configure_subdev_addrs(*subdevice_count, |res, id, addr| {
                    let (frame, handle) = res.unwrap().unwrap();

                    setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(id), None);

                    subdevices.push_back(SubdevState::new(addr));

                    Ok(())
                });

                *self = Self::ConfigureAddresses {
                    subdevices,
                    configured_count: 0,
                }
            }
            Self::ConfigureAddresses { subdevices, configured_count } => {
                if header.command_code != 2 {
                    unreachable!()
                }

                *configured_count += 1;

                if *configured_count as usize != subdevices.len() {
                    return;
                }

                let (frame, handle) = maindevice.prep_wait_for_state(ethercrab::SubDeviceState::Init).unwrap().unwrap();
                setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, None, None);

                *self = Self::SyncInit {
                    subdevices: core::mem::take(subdevices),
                }
            }
            Self::SyncInit { subdevices } => {
                if header.command_code != 7 {
                    unreachable!()
                }

                use ethercrab::EtherCrabWireRead;
                let ctrl = ethercrab::AlControl::unpack_from_slice(&*received);

                if !matches!(ctrl.map(|ctrl| ctrl.state), Ok(ethercrab::SubDeviceState::Init)) {
                    todo!("handle devices that are not in init state during sync");
                }

                for (idx, subdev) in subdevices.iter_mut().enumerate() {
                    subdev.start(maindevice, retry_count, timeout, tx_entries, sock, ring, idx as u16)
                }


                *self = Self::ConfigureSubdevices {
                    subdevices: core::mem::take(subdevices),
                    configured_count: 0,
                }
            }
            Self::ConfigureSubdevices {
                subdevices,
                configured_count,
            } => {
                let id = index.expect("no index set :(");

                let subdev = subdevices.get_mut(usize::from(id)).expect("could not get subdev");


                if !subdev.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, id, identifier) {
                    return;
                }

                *configured_count += 1;

                if *configured_count as usize != subdevices.len() {
                    return;
                }

                let mut subdevs = heapless::Deque::new();
                let devs = core::mem::take(subdevices);

                for subdev in devs.into_iter() {
                    match subdev {
                        SubdevState::Init(dev) => {
                            subdevs.push_back(dev);
                        }
                        _ => unreachable!(),
                    }
                }

                let (frame, handle) = maindevice.prep_latch_receive_times().unwrap().unwrap();

                setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, None, None);

                *self = Self::LatchDcReceive {
                    subdevices: subdevs
                }
            }
            Self::LatchDcReceive {
                subdevices
            } => {
                if header.command_code != 8 {
                    unreachable!()
                }

                let dc_supported_devices = maindevice.prep_latch_dc_times(subdevices.as_mut_slices().0, |res, id| {
                    let (frame, handle) = res.unwrap().unwrap();

                    setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(id), None);
                    Ok(())
                }).unwrap();

                *self = Self::LatchDcTimes { 
                    subdevices: core::mem::take(subdevices),
                    dc_supported_devices,
                    dc_attr_count: 0,
                }
            }
            Self::LatchDcTimes {
                subdevices,
                dc_supported_devices,
                dc_attr_count,
            } => {
                assert_eq!(header.command_code, 4);

                let addr = (u32::from_le_bytes(header.command_raw) >> 16) as u16;
                let id = index.unwrap() as usize;

                use ethercrab::EtherCrabWireRead;
                match (subdevices.get_mut(id), addr) {
                    // dc receive time
                    (Some(dev), 0x0918) => {
                        let bytes = &*received;
                        let dc_receive_time = u64::unpack_from_slice(bytes).unwrap();
                        dev.set_dc_receive_time(dc_receive_time)
                    }
                    // dc time port 0
                    (Some(dev), 0x0900) => {
                        let bytes = &*received;
                        let [time_p0, time_p1, time_p2, time_p3] = <[u32; 4]>::unpack_from_slice(bytes).unwrap();
                        dev.ports.set_receive_times(time_p0, time_p3, time_p1, time_p2);
                    }
                    _ => unreachable!(),
                }

                *dc_attr_count += 1;

                if *dc_attr_count != *dc_supported_devices * 2 {
                    return;
                }

                let master_dc_device = maindevice.prep_configure_dc(subdevices.as_mut_slices().0, ethercrab::std::ethercat_now, |res, id| {
                    let (frame, handle) = res.unwrap().unwrap();

                    setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(id), None);
                    Ok(())
                }).unwrap();

                *self = Self::ConfigureDc {
                    subdevices: core::mem::take(subdevices),
                    master_dc_device,
                    dc_supported_devices: *dc_supported_devices,
                    dc_attr_count: 0,
                }
            }
            Self::ConfigureDc {
                subdevices,
                master_dc_device,
                dc_supported_devices,
                dc_attr_count,
            } => {
                assert_eq!(header.command_code, 5);

                let addr = (u32::from_le_bytes(header.command_raw) >> 16) as u16;
                /// write cmds so theres nothing to read
                if !matches!(addr, 0x0920 | 0x0928) {
                    unreachable!()
                }

                *dc_attr_count += 1;

                if *dc_attr_count != *dc_supported_devices * 2 {
                    return;
                }

                if let Some(master_idx) = master_dc_device {
                    let master = subdevices.get(*master_idx).unwrap();

                    maindevice.dc_reference_configured_address.store(master.configured_address(), std::sync::atomic::Ordering::Relaxed);

                    let (frame, handle) = maindevice.prep_dc_static_sync(master).unwrap().unwrap();
                    setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, None, None);

                    let remaining_iterations = maindevice.config.dc_static_sync_iterations;

                    *self = Self::DcStaticSync {
                        subdevices: core::mem::take(subdevices),
                        master_dc_device: *master_idx,
                        remaining_iterations: remaining_iterations,
                    }
                } else {
                    todo!("non dc supported devices");
                }
            }
            Self::DcStaticSync {
                subdevices,
                master_dc_device,
                remaining_iterations,
            } => {
                assert_eq!(header.command_code, 14);
                if *remaining_iterations > 0 {
                    *remaining_iterations -= 1;
                    let master = subdevices.get(*master_dc_device).unwrap();

                    let (frame, handle) = maindevice.prep_dc_static_sync(master).unwrap().unwrap();
                    setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, None, None);
                } else {
                    let mut devs = heapless::Deque::new();
                    for (id, subdev) in core::mem::take(subdevices).into_iter().enumerate() {
                        let mut state = InitPreOpTransitionState::new();
                        state.start(maindevice, retry_count, timeout, tx_entries, sock, ring, subdev.configured_address(), id as u16);
                        devs.push_back((subdev, state));
                    }

                    *self = Self::PreOpTransition{
                        subdevices: devs,
                        transition_count: 0,
                    }
                }
            }
            Self::PreOpTransition {
                subdevices,
                transition_count,
            } => {
                let idx = index.unwrap() as usize;
                let (dev, state) = subdevices.get_mut(idx).unwrap();

                if state.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, dev.configured_address(), idx as u16, dev, identifier) {
                    *transition_count += 1;

                    if usize::from(*transition_count) == subdevices.len() {
                        let mut devs = heapless::Deque::new();

                        for (id, (mut subdev, _)) in core::mem::take(subdevices).into_iter().enumerate() {
                            let subdev_ref = ethercrab::SubDeviceRef::new(maindevice, subdev.configured_address(), &mut subdev);

                            let cfg = config(subdev_ref);

                            println!("\n\nmoving to pre op\n\n");


                            let mut state = PreOpConfigState::new(cfg, &subdev);

                            state.start(maindevice, retry_count, timeout, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), subdev.configured_address(), id as u16);

                            devs.push_back((subdev, state));
                        }

                        *self = Self::PreOp {
                            subdevices: devs,
                            configured_count: 0,
                        }
                    }
                }
            }
            Self::PreOp {
                subdevices,
                configured_count,
            } => {
                let idx = index.unwrap() as usize;
                let (dev, state) = subdevices.get_mut(idx).unwrap();

                let subdev = ethercrab::SubDeviceRef::new(maindevice, dev.configured_address(), &mut*dev);

                let cfg = config(subdev);

                if state.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring,&dev.config.mailbox.write.unwrap(), &dev.config.mailbox.read.unwrap(), dev.configured_address(), idx as u16, dev, identifier, cfg, pdi_offset) {
                    *configured_count += 1;

                    if usize::from(*configured_count) == subdevices.len() {
                        let mut devs = heapless::Deque::new();

                        for (id, (subdev, _)) in core::mem::take(subdevices).into_iter().enumerate() {
                            println!("\n\nmoving to op\n\n");

                            let mut state = Transition::new(ethercrab::SubDeviceState::Op);

                            state.start(maindevice, retry_count, timeout, tx_entries, sock, ring, subdev.configured_address(), id as u16);

                            devs.push_back((subdev, state));
                        }

                        //TODO: read the error from ryans code to see what it could be

                        *self = Self::SafeOp {
                            subdevices: devs,
                            op_count: 0,
                        }

                        // NOTE: can do a complete access read in order to get the status word, position, velocity,
                        // and torque all in one call
                        //todo!("done 1, move into op");

                        // they use a SubDevicePdi thing to be able to map stuff to the subdevice
                        // - the lifetime is relative to the group
                        //
                        // - the pdi ranges for subdevice need to be changed as they currently are not
                        //      - this is just in the same place where the FnvIndexMap is used
                        //
                        // it does look like its possible just to do reads/writes directly however
                        //
                        // go into op then deal with the motor stuff
                    }
                }
            }
            Self::SafeOp {
                subdevices,
                op_count,
            } => {
                let idx = index.unwrap() as usize;
                let (dev, state) = subdevices.get_mut(idx).unwrap();

                if state.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, dev.configured_address(), idx as u16) {
                    *op_count += 1;
                    if usize::from(*op_count) == subdevices.len() {
                        let mut devs = heapless::Deque::new();

                        for (id, (mut subdev, _)) in core::mem::take(subdevices).into_iter().enumerate() {
                            println!("\n\nmoving to post op (user defined)\n\n");

                            let mut state = T::default();
//jmut user_cb: impl FnMut(ethercrab::SubDeviceRef<'_, &mut ethercrab::SubDevice>, &mut T) -> std::io::Result<()>

                            //let subdev_ref = ethercrab::SubDeviceRef::new(maindevice, subdev.configured_address(), &mut subdev);

                            user_cb(maindevice, &mut subdev, &mut state, None, tx_entries, ring, index.unwrap(), identifier).unwrap();
                            devs.push_back((subdev, state));
                        }

                        *self = Self::Op {
                            subdevices: devs,
                        }
                    }
                }
            }
            Self::Op {
                subdevices,
            } => {
                let idx = index.unwrap() as usize;
                println!("{idx:?}");
                let (dev, state) = subdevices.get_mut(idx).unwrap();
                //let subdev_ref = ethercrab::SubDeviceRef::new(maindevice, dev.configured_address(), &mut*dev);

                user_cb(maindevice, dev, state, Some((received, header)), tx_entries, ring, index.unwrap(), identifier).unwrap();
            }
            _ => unreachable!(),
        }
    }
}

enum SubdevState {
    Initializing {
        configured_addr: u16,
        state: SubdevInitState,
    },
    Init(ethercrab::SubDevice),
}

use ethercrab::EtherCrabWireSized;

enum SubdevInitState {
    ClearEeprom,
    SetEeprom,
    DeviceProperties {
        identity: Option<ethercrab::SubDeviceIdentity>,
        flags: Option<ethercrab::SupportFlags>,
        alias_address: Option<u16>,
        ports: Option<ethercrab::Ports>,
        identity_state: RangeReader<{ethercrab::SubDeviceIdentity::PACKED_LEN}>,
        name_state: NameState<64>,
        complete_access: bool,
    },
}

enum NameState<const N: usize> {
    FindingCategory(CategoryReader),
    ReadingCategory(RangeReader<{ethercrab::SiiGeneral::PACKED_LEN}>),
    FindingStrings(CategoryReader, u8),
    ReadingStrings(StringReader),
    ReadingName(RangeReader<N>),
    Name(Option<heapless::String<N>>),
}

impl <const N: usize> NameState<N> {
    fn new(identifier: u8) -> Self {
        Self::FindingCategory(CategoryReader::new(ethercrab::CategoryType::General, identifier))
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) {
        match self {
            Self::FindingCategory(state) => state.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx),
            _ => unreachable!(),
        }
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &mut MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, index: u16, complete_access: &mut bool,) -> bool {
        use ethercrab::EtherCrabWireRead;
        match self {
            Self::FindingCategory(cat) => {
                if cat.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index) {
                    match core::mem::take(&mut cat.found) {
                        None => *self = Self::Name(None),
                        Some(found) => {
                            let mut reader = RangeReader::new(found.start, found.len, Default::default(), cat.identifier);

                            reader.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index);

                            *self = Self::ReadingCategory(reader)
                        }
                    }
                }
            }
            Self::ReadingCategory(cat) => {
                if cat.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index) {
                    let general_info = ethercrab::SiiGeneral::unpack_from_slice(&cat.buffer).unwrap();
                    *complete_access = general_info.coe_details.contains(ethercrab::CoeDetails::ENABLE_COMPLETE_ACCESS);
                    let mut reader = CategoryReader::new(ethercrab::CategoryType::Strings, cat.identifier);
                    reader.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index);

                    *self = Self::FindingStrings(reader, general_info.name_string_idx);
                }
            }
            Self::FindingStrings(cat, name_idx) => {
                if cat.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index) {
                    match core::mem::take(&mut cat.found) {
                        None => *self = Self::Name(None),
                        Some(found) => {
                            let mut reader = StringReader::new(*name_idx, found.start, cat.identifier);
                            reader.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index);

                            *self = Self::ReadingStrings(reader);
                        }
                    }
                }
            }
            Self::ReadingStrings(strings) => {
                if strings.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index) {
                    match core::mem::take(&mut strings.found) {
                        None => *self = Self::Name(None),
                        Some(found) => {
                            let mut reader = RangeReader::new(found.start, found.len, [0; N], strings.identifier);
                            reader.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index);

                            *self = Self::ReadingName(reader);
                        }
                    }
                }
            }
            Self::ReadingName(name) => {
                if name.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index) {
                    let mut buf = [0; N];
                    core::mem::swap(&mut name.buffer, &mut buf);
                    let mut v = heapless::Vec::from_array(buf);
                    unsafe {
                        v.set_len(name.len as _);
                    }
                    match heapless::String::from_utf8(v) {
                        Ok(str) => *self = Self::Name(Some(str)),
                        Err(_) => *self = Self::Name(None),
                    }
                }
            }
            _ => todo!()
        }
        false
    }
}

struct StringReader {
    first: bool,
    string_offset: u8,
    offset: u16,
    start: u16,
    state: RegisterReadState,
    identifier: u8,
    found: Option<Found>,
}

impl StringReader {
    fn new(string_offset: u8, start: u16, identifier: u8) -> Self {
        Self {
            found: None,
            first: true,
            string_offset: string_offset,
            offset: 0,
            start,
            state: RegisterReadState::RequestRead,
            identifier,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) {
        self.state.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, self.start + (self.offset / 2), idx, self.identifier)
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, index: u16) -> bool {
        if let Some(buf) = self.state.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index, self.identifier) {
            let bytes = &*buf;

            let skip = usize::from(self.offset % 2);
            let bytes = bytes.get(skip..).unwrap();

            let len = if self.first {
                self.first = false;
                let count = bytes[0];
                if count < self.string_offset {
                    return true;
                }
                self.offset += 1;
                bytes[1]
            } else {
                bytes[0]
            };

            // since indices start from 1 in ethercat this is fine to do.
            self.string_offset -= 1;
            self.offset += 1;

            if self.string_offset == 0 {
                // found string!
                self.found = Some(Found {
                    start: self.start + self.offset - 1,
                    len: len as _,
                });
                return true;
            }
            self.offset += len as u16;

            // continue to read.
            self.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index)
        } 
        false
    }
}

impl SubdevState {
    fn new(configured_addr: u16) -> Self {
        Self::Initializing {
            configured_addr,
            state: SubdevInitState::ClearEeprom,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, idx: u16) {
        let configured_addr = match self {
            Self::Initializing { configured_addr, ..}  => configured_addr,
            _ => unreachable!(),
        };
        let (frame, handle) = maindevice.prep_clear_eeprom(*configured_addr).unwrap().unwrap();

        setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), None);
    }


    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &mut MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, idx: u16, identifier: Option<u8>) -> bool {
        match self {
            Self::Initializing {
                configured_addr, 
                state
            } => match state {
                SubdevInitState::ClearEeprom => {
                    if header.command_code != 5 {
                        unreachable!()
                    }

                    let (frame, handle) = maindevice.prep_set_eeprom(*configured_addr, ethercrab::SiiOwner::Master).unwrap().unwrap();

                    setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), None);

                    *state = SubdevInitState::SetEeprom;
                }
                SubdevInitState::SetEeprom => {
                    if header.command_code != 5 {
                        unreachable!()
                    }

                    maindevice.prep_device_properties(*configured_addr, |res| {
                        let (frame, handle) = res.unwrap().unwrap();
                        setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), None);
                        Ok(())
                    });

                    let mut identity_state = RangeReader::new(0x0008, ethercrab::SubDeviceIdentity::PACKED_LEN as u16, Default::default(), 1);

                    identity_state.start(maindevice, retry_count, timeout, tx_entries, sock, ring, *configured_addr, idx);

                    let name_state = NameState::new(2);

                    *state = SubdevInitState::DeviceProperties {
                        identity: None,
                        flags: None,
                        alias_address: None,
                        ports: None,
                        identity_state,
                        name_state,
                        complete_access: false,
                    };
                }
                SubdevInitState::DeviceProperties {
                    identity,
                    flags,
                    alias_address,
                    ports,
                    identity_state,
                    name_state,
                    complete_access,
                } => {
                    if !matches!(header.command_code, 4 | 5) {
                        unreachable!("{}", header.command_code)
                    }

                    // only care about upper 16 bits as thats what stores the register
                    // for fprd commands (which these all are)
                    let addr = (u32::from_le_bytes(header.command_raw) >> 16) as u16;
                    use ethercrab::EtherCrabWireRead;

                    // all taken from definitions in register.rs
                    match addr {
                        // support flags
                        0x0008 => {
                            *flags = Some(ethercrab::SupportFlags::unpack_from_slice(&*received).unwrap());
                        }
                        // station alias
                        0x0012 => *alias_address = Some(u16::unpack_from_slice(&*received).unwrap()),
                        // dl status
                        0x0110 => {
                            let status = ethercrab::DlStatus::unpack_from_slice(&*received).unwrap();
                            *ports = Some(ethercrab::Ports::new(status.link_port0, status.link_port3, status.link_port1, status.link_port2));
                        }
                        0x0502 | 0x0508 => {
                            match identifier {
                                Some(1) => {
                                    if identity_state.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, *configured_addr, idx) {
                                        *identity = Some(ethercrab::SubDeviceIdentity::unpack_from_slice(&identity_state.buffer).unwrap());
                                        name_state.start(maindevice, retry_count, timeout, tx_entries, sock, ring, *configured_addr, idx);
                                    }
                                }
                                Some(2) => {
                                    if name_state.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, *configured_addr, idx, complete_access) {
                                        todo!()
                                    }
                                }
                                _ => unreachable!()
                            }
                        }
                        reg => unreachable!("{:#x}", reg),
                    }
                    match (identity, name_state, flags, alias_address, ports) {
                        (Some(identity), NameState::Name(name), Some(flags), Some(alias), Some(ports)) => {
                            println!("name: {name:?}, \nidentity: {identity:?}");
                            // for some reason the name will not work with the library, even though
                            // the types match
                            let mut subdev = ethercrab::SubDevice::new_from_io_uring(*configured_addr, *alias, idx, *identity, Default::default(), *flags, *ports);
                            // this will be used later when configuring mailboxes
                            subdev.config.mailbox.complete_access = *complete_access;

                            *self = Self::Init(subdev);
                            return true;
                        }
                        _ => (),
                    }
                }
            }
            _ => unreachable!(),
        }
        false
    }
}

enum RegisterReadState {
    RequestRead,
    WaitForDevice,
    ReadData,
}

#[derive(Debug)]
struct Found {
    start: u16,
    len: u16,
}

// NOTE: this will return a Range which can be read with rangereader :)
struct CategoryReader {
    found: Option<Found>,
    state: RegisterReadState,
    addr: u16,
    category: ethercrab::CategoryType,
    empty_category_count: u16,
    identifier: u8,
}

impl CategoryReader {
    fn new(category: ethercrab::CategoryType, identifier: u8) -> Self {
        Self {
            found: None,
            state: RegisterReadState::RequestRead,
            //addr: SII_FIRST_CATEGORY_START,
            addr: 0x0040u16,
            category,
            empty_category_count: 0,
            identifier,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) {
        self.state.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, self.addr, idx, self.identifier)
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, index: u16) -> bool {
        if let Some(buf) = self.state.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index, self.identifier) {
            let bytes = &*buf;

            if self.addr.checked_add(2).is_none() {
                // could not find category or the end marker
                println!("could not find category or end marker");
                self.found = None;
                return true;
            }

            let (ty, len) = {
                let (ty, rem) = bytes.split_first_chunk::<2>().unwrap();
                let (len, _) = rem.split_first_chunk::<2>().unwrap();
                (ty, len)
            };

            // from the category type and length words
            self.addr += 2;
            use ethercrab::CategoryType;

            let category_type = CategoryType::from(u16::from_le_bytes(*ty));
            let len_words = u16::from_le_bytes(*len);

            if len_words == 0 {
                self.empty_category_count += 1;
            }

            if self.empty_category_count >= 32 {
                // whole bunch of empty categories
                println!("could only find empty categories");
                return true;
            }

            println!("ty: {category_type:?}");

            match category_type {
                cat if cat == self.category => {
                    self.found = Some(Found {
                        start: self.addr,
                        len: len_words * 2,
                    });
                    return true
                }
                CategoryType::End => {
                    self.found = None;
                    return true
                }
                _ => (),
            }

            self.addr += len_words;
            // did not find desired category, continue
            self.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index)
        } 
        false
    }
}

enum CategoryIter<const N: usize> {
    Categories(CategoryReader),
    Category(RangeReader<N>, Found),
}

impl <const N: usize> CategoryIter<N> {
    fn new(category: ethercrab::CategoryType, identifier: u8) -> Self {
        Self::Categories(CategoryReader::new(category, identifier))
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) {
        match self {
            Self::Categories(cat) => cat.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx),
            _ => unreachable!(),
        }
    }

    // returns Some(..) if iteration is ready, Some(true) if more expected to follow, otherwise
    // Some(false)
    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader,  maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) -> Option<bool> {
        match self {
            Self::Categories(cat) => {
                if cat.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx) {
                    match core::mem::take(&mut cat.found) {
                        // could not find category :(
                        None => return Some(false),
                        Some(found) => {
                            let mut reader = RangeReader::new(found.start, N as _, [0; N], cat.identifier);
                            reader.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);
                            *self = Self::Category(reader, found);
                        }
                    }
                }
            }
            Self::Category(cat, found) => {
                if cat.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx) {
                    if cat.start + (cat.offset / 2) >= found.start + (found.len / 2) {
                        return Some(false)
                    }

                    /*
                    //cat.offset += N as u16;

                    // byte to word size
                    //cat.start += (cat.offset as u16) / 2;
                    //cat.offset = (cat.offset + cat.offset) % 2;
                    //cat.offset = cat.offset % 2;
                    */
                    cat.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);

                    return Some(true)
                }
            }
        }
        None
    }

    fn buffer(&self) -> Option<&[u8]> {
        match self {
            Self::Category(cat, found) => Some(&cat.buffer),
            _ => None,
        }
    }
}

struct RangeReader<const N: usize> {
    start: u16,
    offset: u16,
    len: u16,
    buffer: [u8; N],
    state: RegisterReadState,
    identifier: u8,
}

impl <const N: usize> RangeReader<N> {
    fn new(start: u16, len: u16, buffer: [u8; N], identifier: u8) -> Self {
        Self {
            start,
            len,
            buffer,
            state: RegisterReadState::RequestRead,
            offset: 0,
            identifier,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) {
        self.state.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, self.start + (self.offset / 2), idx, self.identifier)
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, index: u16) -> bool {
        if let Some(buf) = self.state.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index, self.identifier) {
            let bytes = &*buf;

            let skip = usize::from(self.offset % 2);
            let chunk = bytes.get(skip..).unwrap();

            let min_len = core::cmp::min(usize::from(self.len), self.buffer.len());
            let remaining_buf = &mut self.buffer[usize::from(core::cmp::min(self.offset % (N as u16), self.len))..min_len];

            if remaining_buf.len() <= chunk.len() {
                let chunk = &chunk[..remaining_buf.len()];
                remaining_buf.copy_from_slice(chunk);
                self.offset += remaining_buf.len() as u16;
                //self.offset = self.buffer.len() as u16;
                return true;
            }

            self.offset += chunk.len() as u16 ;
            let buf = &mut remaining_buf[..chunk.len()];
            buf.copy_from_slice(chunk);
            // continue to read.
            self.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, index);
        } 
        false
    }
}

impl RegisterReadState {
    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, start_addr: u16, idx: u16, identifier: u8) {
        let (frame, handle) = maindevice.prep_read_eeprom_chunk(configured_addr, start_addr).unwrap().unwrap();
        setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), Some(identifier));
        *self = Self::RequestRead;
    }

    fn update<'p>(&mut self, received: ReceivedPdu<'p>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, index: u16, identifier: u8) -> Option<ReceivedPdu<'p>> {
        match self {
            Self::RequestRead => {
                let (frame, handle) = maindevice.prep_wait_for_eeprom_chunk(configured_addr).unwrap().unwrap();

                setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(index), Some(identifier));
                *self = Self::WaitForDevice;
            }
            Self::WaitForDevice => {
                use ethercrab::EtherCrabWireRead;
                let ctrl = ethercrab::SiiControl::unpack_from_slice(&*received).unwrap();
                let (frame, handle) = if ctrl.busy {
                    // resubmit the wait req 
                    maindevice.prep_wait_for_eeprom_chunk(configured_addr)
                } else {
                    *self = Self::ReadData;
                    // send a read req
                    maindevice.prep_read_available_eeprom_chunk(configured_addr, ctrl)
                }.unwrap().unwrap();

                setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(index), Some(identifier));
            }
            Self::ReadData => {
                return Some(received)
            }
        }
        None
    }
}

fn setup_write(frame: ethercrab::SendableFrame, handle: ethercrab::PduResponseHandle, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: Option<u16>, identifier: Option<u8>) {
    //println!("writing id: {identifier:?}");
    let mut buf = TxBuf::new(&handle, retry_count, configured_addr, identifier);

    frame.send_blocking(|bytes| {
        let id = buf.idx();
        let tx_entry = buf.update(bytes, &sock);
        setup_timeout(&handle, ring, timeout_duration);

        while unsafe { ring.submission().push(tx_entry).is_err() } {
            ring.submit().expect("could not submit ops");
        }
        ring.submit().unwrap();
        Ok(bytes.len())
    });

    tx_entries.insert(buf.idx(), buf);
}

enum InitPreOpTransitionState {
    SetEepromMaster,
    SyncManagers(CategoryIter<{ethercrab::SyncManager::PACKED_LEN}>, heapless::Vec<ethercrab::SyncManager, 8>),
    GetMailboxConfig(heapless::Vec<ethercrab::SyncManager, 8>, RangeReader<{ethercrab::DefaultMailbox::PACKED_LEN}>),
    ConfigureMailboxSms(SyncManagerMbxConfig<8>),
    SetEepromPdi,
    PreOpTransition(Transition),
    /*
    PreOpTransition,
    WaitForPreOp,
    */
    CoeSyncManagers(SdoRead<heapless::Vec<ethercrab::SyncManagerType, 16>>),
    ResetEepromMaster,
}

impl InitPreOpTransitionState {
    fn new() -> Self {
        Self::SetEepromMaster
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) {
        let (frame, handle) = maindevice.prep_set_eeprom(configured_addr, ethercrab::SiiOwner::Master).unwrap().unwrap();

        setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), None);
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16, subdev: &mut ethercrab::SubDevice, identifier: Option<u8>) -> bool {
        match self {
            Self::SetEepromMaster => {
                let mut state = CategoryIter::new(ethercrab::CategoryType::SyncManager, 0);
                state.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);

                *self = Self::SyncManagers(state, Default::default());
            }
            Self::SyncManagers(managers, collected) => {
                if let Some(more) = managers.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx) {
                    if let Some(buf) = managers.buffer() {
                        use ethercrab::EtherCrabWireRead;
                        let mgr = ethercrab::SyncManager::unpack_from_slice(&buf).unwrap();

                        collected.push(mgr);
                    } else {
                        panic!("could not find sync manager")
                    }

                    if !more {
                        println!("managers: {collected:?}");

                        let mut mbx_config = RangeReader::new(0x0018, ethercrab::DefaultMailbox::PACKED_LEN as _, Default::default(), 0);

                        mbx_config.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);

                        println!("\ngetting mbx config\n");
                        *self = Self::GetMailboxConfig(core::mem::take(collected), mbx_config);
                    }
                }
            }
            Self::GetMailboxConfig(sync_managers, config) => {
                if config.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx) {
                    use ethercrab::EtherCrabWireRead;
                    let cfg = ethercrab::DefaultMailbox::unpack_from_slice(&config.buffer).unwrap();

                    let mut mbx_cfg = SyncManagerMbxConfig::new(core::mem::take(sync_managers), cfg);
                    mbx_cfg.update(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);

                    println!("\nconfiguring mailboxes\n");
                    *self = Self::ConfigureMailboxSms(mbx_cfg);
                }
            }
            Self::ConfigureMailboxSms(cfg) => {
                //println!("configure recv: {:?}", &*received);
                if cfg.update(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx) {
                    let read_mbx = core::mem::take(&mut cfg.read_mbx);
                    let write_mbx = core::mem::take(&mut cfg.write_mbx);

                    subdev.config.mailbox.has_coe = cfg.default_mbx.supported_protocols.contains(ethercrab::MailboxProtocols::COE) && read_mbx.is_some_and(|mbox| mbox.len > 0);

                    subdev.config.mailbox.read = read_mbx;
                    subdev.config.mailbox.write = write_mbx;

                    subdev.config.mailbox.supported_protocols = cfg.default_mbx.supported_protocols;

                    println!("\nsetting eeprom back to pdi\n");

                    let (frame, handle) = maindevice.prep_set_eeprom(configured_addr, ethercrab::SiiOwner::Pdi).unwrap().unwrap();

                    setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), None);


                    *self = Self::SetEepromPdi;
                }
            }
            Self::SetEepromPdi => {
                let mut state = Transition::new(ethercrab::SubDeviceState::PreOp);
                state.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);
                *self = Self::PreOpTransition(state);
            }
            Self::PreOpTransition(transition) => {
                if transition.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx) {
                    // onto setting up stuff for coe
                    if !subdev.config.mailbox.complete_access {
                        todo!("support for non complete access devices");
                    }

                    let mbx_count = subdev.mailbox_counter();
                    let mut sdo_read = SdoRead::new(mbx_count, ethercrab::sync_manager_channel::SM_TYPE_ADDRESS, ethercrab::SubIndex::Complete);

                    println!("reading sync managers from coe");

                    sdo_read.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), configured_addr, identifier, idx);

                    *self = Self::CoeSyncManagers(sdo_read);
                }
            }
            Self::CoeSyncManagers(s) => {
                if let Some(mgrs) = s.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, &subdev.config.mailbox.write.unwrap(), &subdev.config.mailbox.read.unwrap(), configured_addr, identifier, idx) {
                    subdev.config.mailbox.coe_sync_manager_types = mgrs;

                    println!("resetting eeprom back to master");

                    let (frame, handle) = maindevice.prep_set_eeprom(configured_addr, ethercrab::SiiOwner::Master).unwrap().unwrap();

                    setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), None);

                    *self = Self::ResetEepromMaster;
                }
            }
            Self::ResetEepromMaster => {
                return true;
            }
        }
        false
    }
}

#[derive(Debug)]
struct SyncManagerMbxConfig<const N: usize> {
    default_mbx: ethercrab::DefaultMailbox,
    read_mbx: Option<ethercrab::Mailbox>,
    write_mbx: Option<ethercrab::Mailbox>,
    iter: std::iter::Enumerate<heapless::vec::IntoIter<ethercrab::SyncManager, N, usize>>,
}

impl <const N: usize> SyncManagerMbxConfig<N> {
    fn new(vec: heapless::Vec<ethercrab::SyncManager, N>, default_mbx: ethercrab::DefaultMailbox) -> Self {
        Self {
            default_mbx,
            iter: vec.into_iter().enumerate(),
            read_mbx: None,
            write_mbx: None,
        }
    }

    fn update(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) -> bool {
        for (sm_idx, sync_manager) in self.iter.by_ref() {
            use ethercrab::SyncManagerType;
            match sync_manager.usage_type() {
                SyncManagerType::MailboxWrite => {
                    println!("mbx write");
                    let ((frame, handle), _) = maindevice.prep_write_sm_config(configured_addr, sm_idx as u8, &sync_manager, self.default_mbx.subdevice_receive_size).unwrap().unwrap();

                    setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), None);

                    self.write_mbx = Some(ethercrab::Mailbox {
                        address: sync_manager.start_addr,
                        len: self.default_mbx.subdevice_receive_size,
                        sync_manager: sm_idx as u8,
                    });
                    return false;
                }
                SyncManagerType::MailboxRead => {
                    println!("mbx read");
                    let ((frame, handle), _) = maindevice.prep_write_sm_config(configured_addr, sm_idx as u8, &sync_manager, self.default_mbx.subdevice_send_size).unwrap().unwrap();
                    setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), None);

                    self.read_mbx = Some(ethercrab::Mailbox {
                        address: sync_manager.start_addr,
                        len: self.default_mbx.subdevice_send_size,
                        sync_manager: sm_idx as u8,
                    });
                    return false
                }
                _ => continue,
            }
        }
        true
    }
}

#[derive(Debug)]
enum WriteMbxState {
    Full,
    Ready,
}

impl WriteMbxState {
    fn new() -> Self {
        Self::Full
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: u8, idx: u16) {
        let (frame, handle) = maindevice.prep_mailbox_sync_manager_status(configured_addr, write_mbx.sync_manager).unwrap().unwrap();

        setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), Some(identifier));
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: u8, idx: u16) -> bool {
        //println!("write buf: {:?}", &*received);
        match self {
            Self::Full => {
                use ethercrab::EtherCrabWireRead;
                let sm_status = ethercrab::sync_manager_channel::Status::unpack_from_slice(&*received).unwrap();

                //println!("write status: {sm_status:?}");

                if sm_status.mailbox_full {
                    self.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, configured_addr, identifier, idx);
                    false
                } else {
                    *self = Self::Ready;
                    true
                }
            }
            _ => unreachable!(),
        }
    }
}

#[derive(Debug)]
enum ReadMbxState {
    Full,
    Flush,
    Ready,
}

impl ReadMbxState {
    fn new() -> Self {
        Self::Full
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: u8, idx: u16) {
        let (frame, handle) = maindevice.prep_mailbox_sync_manager_status(configured_addr, read_mbx.sync_manager).unwrap().unwrap();

        setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), Some(identifier));
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: u8, idx: u16) -> bool {
        //println!("read buf: {:?}", &*received);
        match self {
            Self::Full => {
                use ethercrab::EtherCrabWireRead;
                let sm_status = ethercrab::sync_manager_channel::Status::unpack_from_slice(&*received).unwrap();
                //println!("read status: {sm_status:?}");

                if !sm_status.mailbox_full {
                    *self = Self::Ready;
                    return true;
                }

                // need to flush whatever is in the rx mailbox of the device
                let (frame, handle) = unsafe {
                    maindevice.prep_read(configured_addr, read_mbx.address, read_mbx.len).unwrap().unwrap()

                };

                setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), Some(identifier));
                *self = Self::Flush;
            }
            Self::Flush => {
                self.start(maindevice, retry_count, timeout, tx_entries, sock, ring, read_mbx, configured_addr, identifier, idx);
                *self = Self::Full;
            }
            _ => unreachable!(),
        }
        false
    }
}

#[derive(Debug)]
struct CoeMailboxState {
    rx: ReadMbxState,
    tx: WriteMbxState,
}

impl CoeMailboxState {
    fn new() -> Self {
        Self {
            rx: ReadMbxState::new(),
            tx: WriteMbxState::new(),
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) {
        self.tx.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, configured_addr, 1 | (identifier.unwrap_or(0) << 2) , idx);
        self.rx.start(maindevice, retry_count, timeout, tx_entries, sock, ring, read_mbx, configured_addr, 2 | (identifier.unwrap_or(0) << 2), idx);
    }


    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) -> bool {
        // get only the first 2 bits that are used in the read
        //println!("{identifier:?}");
        match identifier.map(|id| id & 0b11) {
            Some(1) => {
                if self.tx.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, configured_addr, 1, idx) && matches!(self.rx, ReadMbxState::Ready) {
                    return true
                }
            }
            Some(2) => {
                if self.rx.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, read_mbx, configured_addr, 2, idx) && matches!(self.tx, WriteMbxState::Ready) {
                    return true
                }
            }
            _ => unreachable!(),
        }
        false
    }
}

#[derive(Debug)]
struct MbxWriteRead<R> {
    req: R,
    state: MbxWriteReadState,
}

#[derive(Debug)]
enum MbxWriteReadState {
    MailboxFull(CoeMailboxState),
    WriteRead {
        write: CoeWrite,
        read: CoeRead,
    }
}

impl <R: ethercrab::coe::services::CoeServiceRequest> MbxWriteRead<R> {
    fn new(request: R) -> Self {
        Self {
            req: request,
            state: MbxWriteReadState::MailboxFull(CoeMailboxState::new()),
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) {
        //println!("\n\nread: {read_mbx:?},\n write: {write_mbx:?}");
        match &mut self.state {
            MbxWriteReadState::MailboxFull(m) => m.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx),
            _ => unreachable!(),
        }
    }

    fn update<'p>(&mut self, received: ReceivedPdu<'p>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) -> Option<(R, ReceivedPdu<'p>)> {
        match &mut self.state {
            MbxWriteReadState::MailboxFull(m) => {
                if m.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                    //println!("in update, read mbx: {read_mbx:?}, write mbx: {write_mbx:?}");

                    let mut read = CoeRead::new();
                    let mut write = CoeWrite::new();

                    //println!("configured addr: {configured_addr:?}");

                    //NOTE: these are the only places that are allowed to have this

                    read.start(maindevice, retry_count, timeout, tx_entries, sock, ring, read_mbx, configured_addr, idx, Some(1 | ((!0b11) & identifier.unwrap_or(0))));

                    let bytes = self.req.pack();

                    //println!("encoded req: {:?}", bytes.as_ref());

                    write.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, configured_addr, idx, Some(2 | ((!0b11) & identifier.unwrap_or(0))), bytes.as_ref());

                    self.state = MbxWriteReadState::WriteRead {
                        read,
                        write,
                    };
                }
            }
            MbxWriteReadState::WriteRead {
                read,
                write,
            } => {
                match identifier.map(|id| id & 0b11) {
                    Some(2) => {
                        //println!("write bytes: {:?}", &*received);
                        let (address, reg) = {
                            let raw = u32::from_le_bytes(header.command_raw);
                            let reg = (raw >> 16) as u16;
                            let addr = raw as u16;
                            (addr, reg)
                        };
                        //println!("header: {header:?} ({address} {reg})");
                    },

                    Some(1) => {
                        let (address, reg) = {
                            let raw = u32::from_le_bytes(header.command_raw);
                            let reg = (raw >> 16) as u16;
                            let addr = raw as u16;
                            (addr, reg)
                        };
                        //println!("header: {header:?} ({address} {reg})");
                        if let Some(bytes) = read.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, read_mbx, configured_addr, identifier, idx) {
                            //println!("{:?}", &*bytes);

                            let res = ethercrab::SubDevice::parse_coe_service_reponse(bytes, &self.req).unwrap();

                            return Some(res)
                        }
                    }
                    o => unreachable!("{o:?}"),
                }
            }
        }
        None
    }
}

#[derive(Debug)]
enum CoeWrite {
    Sent,
    Received,
}

impl CoeWrite {
    fn new() -> Self {
        Self::Sent
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, configured_addr: u16, idx: u16, identifier: Option<u8>, bytes: &[u8]) {
        //println!("\nwriting {bytes:02x?} to mbx {} on addr {configured_addr} with len {}", write_mbx.address, write_mbx.len);

        let (frame, handle) = unsafe {
            maindevice.prep_write(configured_addr, write_mbx.address, write_mbx.len, bytes).unwrap().unwrap()
        };

        setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), identifier);
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) {
        *self = Self::Received;
    }
}

#[derive(Debug)]
enum CoeRead {
    Empty,
    Ready,
}

impl CoeRead {
    fn new() -> Self {
        Self::Empty
    }
    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, read_mbx: &ethercrab::Mailbox, configured_addr: u16, idx: u16, identifier: Option<u8>) {
        let (frame, handle) = maindevice.prep_mailbox_sync_manager_status(configured_addr, read_mbx.sync_manager).unwrap().unwrap();
        setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), identifier);
    }

    fn update<'p>(&mut self, received: ReceivedPdu<'p>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) -> Option<ReceivedPdu<'p>> {
        match self {
            Self::Empty => {
                use ethercrab::EtherCrabWireRead;
                let status = ethercrab::sync_manager_channel::Status::unpack_from_slice(&*received).unwrap();
                //println!("read: {status:?}");

                if !status.mailbox_full {
                    self.start(maindevice, retry_count, timeout, tx_entries, sock, ring, read_mbx, configured_addr, idx, identifier);
                    return None;
                }

                let (frame, handle) = unsafe { 
                    maindevice.prep_read(configured_addr, read_mbx.address, read_mbx.len).unwrap().unwrap()
                };
                setup_write(frame, handle, retry_count, timeout, tx_entries, sock, ring, Some(idx), identifier);

                *self = Self::Ready;
            }
            Self::Ready => {
                return Some(received)
            }
        }
        None
    }
}

struct SdoRead<T> {
    inner: MbxWriteRead<ethercrab::coe::services::SdoNormal>,
    ty: core::marker::PhantomData<T>,
}

impl <T: ethercrab::EtherCrabWireReadSized> SdoRead<T> {
    fn new(mailbox_count: u8, index: u16, subindex: impl Into<ethercrab::SubIndex>) -> Self {
        let req = ethercrab::coe::services::upload(mailbox_count, index, subindex.into());
        let inner = MbxWriteRead::new(req);

        Self {
            inner,
            ty: core::marker::PhantomData,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) {
        self.inner.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx)
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) -> Option<T> {
        if let Some((header, bytes)) = self.inner.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
            use ethercrab::EtherCrabWireRead;
            let payload = if header.sdo_header.expedited_transfer {
                let len = 4usize.saturating_sub(usize::from(header.sdo_header.size));
                &bytes[..len]
            } else {
                let len = header.header.length.saturating_sub(0x0a);
                let size = u32::unpack_from_slice(&*bytes).unwrap();

                let data = bytes.get(u32::PACKED_LEN..).unwrap();
                if size > bytes.len() as u32 {
                    todo!("bad size: {size:?}");
                } else if size < len as u32 {
                    todo!("bad len");
                }

                data.get(..(len as usize)).unwrap()
            };

            let data = T::unpack_from_slice(payload).unwrap();
            return Some(data);
        }
        None
    }

    fn update_raw<'p>(&mut self, received: ReceivedPdu<'p>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) -> Option<(ethercrab::coe::services::SdoNormal, ReceivedPdu<'p>)> {
        self.inner.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx)
    }
}

#[derive(Debug)]
struct PdoObject(u32);

impl PdoObject {
    const fn new<T: ethercrab::EtherCrabWireSized>(index: u16, subindex: u8) -> Self {
        Self((index as u32) << 16 | (subindex as u32) << 8 | (T::PACKED_LEN as u32 * 8 & 0xFF))
    }

    const fn len_bytes(&self) -> u16 {
        // lower 8 bits are object size
        let bits = (self.0 & 0xFF) as u16;
        // round to nearest byte
        (bits + 7) / 8
    }
}

struct PdoMapping<'a> {
    index: u16,
    objects: &'a [PdoObject],
}

impl <'a> PdoMapping<'a> {
    fn new(index: u16, objects: &'a [PdoObject]) -> Self {
        Self {
            index,
            objects,
        }
    }

    fn len_bytes(&self) -> u16 {
        self.objects.iter().map(|obj| obj.len_bytes()).sum()
    }

    fn start_map(&'a self, subdev: &ethercrab::SubDevice) -> PdoMap<'a> {
        PdoMap {
            index: self.index,
            objects: self.objects,
            state: PdoMapState::Clear(SdoWrite::new(subdev, self.index, 0, 0)),
        }
    }
}

#[derive(Debug)]
struct PdoMap<'a> {
    index: u16,
    objects: &'a [PdoObject],
    state: PdoMapState,
    //mbx_count: u8,
}

impl <'a> PdoMap<'a> {
    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) {
        match &mut self.state {
            PdoMapState::Clear(c) => c.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx),
            _ => unreachable!(),
        }
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16, subdev: &ethercrab::SubDevice) -> bool {
        //println!("{:?}", self.state);
        match &mut self.state {
            PdoMapState::Clear(c) => {
                if let Some(_) = c.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                    if let Some(obj) = self.objects.get(0) {
                        let mut s = SdoWrite::new(subdev, self.index, 1, obj.0);
                        s.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier.map(|id| id >> 2), idx);
                        self.state = PdoMapState::Map(s, 0);
                    } else {
                        return true;
                    }
                }
            }
            PdoMapState::Map(s, subidx) => {
                if let Some(_) = s.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                    *subidx += 1;
                    if let Some(obj) = self.objects.get((*subidx as usize)) {
                        let mut new_s = SdoWrite::new(subdev, self.index, *subidx + 1, obj.0);
                        new_s.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier.map(|id| id >> 2), idx);
                        *s = new_s;
                    } else {
                        let mut s = SdoWrite::new(subdev, self.index, 0, self.objects.len() as u8);

                        s.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier.map(|id| id >> 2), idx);
                        
                        self.state = PdoMapState::SetCount(s);
                    }
                }
            }
            PdoMapState::SetCount(s) => {
                if let Some(_) = s.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                    return true
                }
            }
        }
        false
    }
}

#[derive(Debug)]
enum PdoMapState<T = u32> {
    Clear(SdoWrite<u8>),
    Map(SdoWrite<T>, u8),
    SetCount(SdoWrite<u8>),
}

struct PdoConfig<'a, const I: usize, const O: usize> {
    inputs: [PdoMapping<'a>; I],
    outputs: [PdoMapping<'a>; O],
}

impl <'a, const I: usize, const O: usize> PdoConfig<'a, I, O> {
    fn new(
        inputs: [PdoMapping<'a>; I],
        outputs: [PdoMapping<'a>; O],
    ) -> Self {
        Self {
            inputs,
            outputs,
        }
    }
}

enum PdoConfigState<'a> {
    Sdo {
        input: Option<(PdoMap<'a>, u16)>,
        output: Option<(PdoMap<'a>, u16)>,
    },
    SyncManagers {
        input: Option<(PdoMapState<u16>, u16)>,
        output: Option<(PdoMapState<u16>, u16)>,
    }
}

struct PdoMappingConfig<'a> {
    state: PdoConfigState<'a>,
}

impl <'a> PdoMappingConfig<'a> {
    fn new<const I: usize, const O: usize>(config: &'a PdoConfig<'a, I, O>, subdev: &ethercrab::SubDevice) -> Self {
        let input = config.inputs.get(0).map(|input| (input.start_map(subdev), 0));
        //let output = config.outputs.get(0).map(|input| (input.start_map(subdev.mailbox_counter()), 0));

        Self {
            state: PdoConfigState::Sdo {
                input,
                output: None,
            }
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) {
        match &mut self.state {
            PdoConfigState::Sdo {
                input,
                output,
            } => {
                if let Some((input, _)) = input.as_mut() {
                    input.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(1 | (identifier.unwrap_or(0) << 2)), idx)
                }

                if let Some((output, _)) = output.as_mut() {
                    output.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(2 | (identifier.unwrap_or(0) << 2)), idx)
                }
            }
            _ => unreachable!(),
        }
    }

    fn update<const I: usize, const O: usize>(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16, subdev: &ethercrab::SubDevice, config: &'a PdoConfig<'a, I, O>) -> bool {
        // this is a mess.
        match &mut self.state {
            PdoConfigState::Sdo {
                input,
                output,
            } => {

                macro_rules! to_sync_managers {
                    () => {
                        let input = if !config.inputs.is_empty() {
                            let mut write = SdoWrite::new(subdev, 0x1c10 + 2, 0, 0);
                            write.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(1), idx);
                            Some((PdoMapState::Clear(write), 0))
                        } else {
                            None
                        };

                        /*
                        let output = if !config.outputs.is_empty() {
                            let mut write = SdoWrite::new(subdev, 0x1c10 + 2 + (config.inputs.len() as u16), 0, 0);
                            write.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(2), idx);
                            Some((PdoMapState::Clear(write), 0))
                        } else {
                            None
                        };
                        */

                        self.state = PdoConfigState::SyncManagers {
                            input,
                            output: None,
                        };
                    }
                }

                //println!("reading id: {identifier:?}");
                match identifier.map(|id| (id >> 2) & 0b11) {
                    Some(1) => {
                        let (uinput, input_idx) = input.as_mut().unwrap();
                        if uinput.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx, subdev) {
                            *input_idx += 1;

                            if let Some(cfg) = config.inputs.get(*input_idx as usize) {
                                let mut map = cfg.start_map(subdev);

                                map.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(1), idx);

                                *uinput = map;
                            } else {
                                *input = None;

                                *output = config.outputs.get(0).map(|output| (output.start_map(subdev), 0));
                                // NOTE: could not get it working in parallel, so this does it
                                // sequentially lmao
                                match output {
                                    Some((o, _)) => {
                                        o.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(2), idx);
                                    }
                                    None => {
                                        to_sync_managers!();
                                    }
                                }
                            }
                        }
                    }
                    Some(2) => {
                        let (uoutput, output_idx) = output.as_mut().unwrap();
                        if uoutput.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx, subdev) {
                            *output_idx += 1;

                            if let Some(cfg) = config.inputs.get(*output_idx as usize) {
                                let mut map = cfg.start_map(subdev);

                                map.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(2), idx);

                                *uoutput = map;
                            } else {
                                *output = None;

                                if input.is_none() {
                                    to_sync_managers!();
                                }
                            }
                        }
                    }
                    _ => unreachable!(),
                } }
            PdoConfigState::SyncManagers {
                input,
                output,
            } => {
                match identifier.map(|id| (id >> 2) & 0b11) {
                    Some(1) => {
                        let (uinput, input_idx) = input.as_mut().unwrap();

                        match uinput {
                            PdoMapState::Clear(c) => {
                                if let Some(_) = c.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                                    let input = config.inputs.get(0).unwrap();
                                    let mut s = SdoWrite::new(subdev, 0x1c10 + 2, 1, input.index);
                                    s.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(1), idx);

                                    *uinput = PdoMapState::Map(s, 0);
                                }
                            }
                            PdoMapState::Map(w, count) => {
                                if let Some(_) = w.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                                    *count += 1;
                                    if let Some(input) = config.inputs.get(*count as usize) {
                                        let mut s = SdoWrite::new(subdev, 0x1c10 + 2 + (*count as u16), *count + 1, input.index);
                                        s.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(1), idx);
                                        *w = s;
                                    } else {

                                        let mut s = SdoWrite::new(subdev, 0x1c10 + 2, 0, config.inputs.len() as u8);

                                        s.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(1), idx);
                                        
                                        *uinput = PdoMapState::SetCount(s);
                                    }
                                }
                            }
                            PdoMapState::SetCount(c) => {
                                if let Some(_) = c.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                                    *input_idx += 1;
                                    if let Some(next) = config.inputs.get(*input_idx as usize) {
                                        let mut write = SdoWrite::new(subdev, 0x1c10 + 2 + *input_idx, 0, 0);
                                        write.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(1), idx);

                                        *uinput = PdoMapState::Clear(write);
                                    } else {
                                        *input = None;

                                        *output = if !config.outputs.is_empty() {
                                            let mut write = SdoWrite::new(subdev, 0x1c10 + 2 + (config.inputs.len() as u16), 0, 0);
                                            // NOTE: same as before, to do sequentially as parallel
                                            // didnt work
                                            write.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(2), idx);
                                            Some((PdoMapState::Clear(write), 0))
                                        } else {
                                            None
                                        };

                                        if output.is_none() {
                                            return true;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Some(2) => {
                        let (uoutput, output_idx) = output.as_mut().unwrap();

                        match uoutput {
                            PdoMapState::Clear(c) => {
                                if let Some(_) = c.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                                    let output = config.outputs.get(0).unwrap();
                                    let mut s = SdoWrite::new(subdev, 0x1c10 + 2 + (config.inputs.len() as u16), 1, output.index);
                                    s.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(2), idx);

                                    *uoutput = PdoMapState::Map(s, 0);
                                }
                            }
                            PdoMapState::Map(w, count) => {
                                if let Some(_) = w.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                                    *count += 1;
                                    if let Some(output) = config.outputs.get(*count as usize) {
                                        let mut s = SdoWrite::new(subdev, 0x1c10 + 2 + (*count as u16) + (config.inputs.len() as u16), *count + 1, output.index);
                                        s.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(2), idx);
                                        *w = s;
                                    } else {

                                        let mut s = SdoWrite::new(subdev, 0x1c10 + 2 + (config.inputs.len() as u16), 0, config.outputs.len() as u8);

                                        s.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(2), idx);
                                        
                                        *uoutput = PdoMapState::SetCount(s);
                                    }
                                }
                            }
                            PdoMapState::SetCount(c) => {
                                if let Some(_) = c.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
                                    *output_idx += 1;
                                    if let Some(next) = config.outputs.get(*output_idx as usize) {
                                        let mut write = SdoWrite::new(subdev, 0x1c10 + 2 + *output_idx + (config.inputs.len() as u16), 0, 0);
                                        write.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, Some(2), idx);

                                        *uoutput = PdoMapState::Clear(write);
                                    } else {
                                        *output = None;

                                        if input.is_none() {
                                            return true;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }
        false
    }
}

#[derive(Debug)]
struct SdoWrite<T> {
    inner: MbxWriteRead<ethercrab::coe::services::SdoExpeditedDownload>,
    ty: core::marker::PhantomData<T>,
}

impl <T: ethercrab::EtherCrabWireWrite + std::fmt::Debug> SdoWrite<T> {
    fn new(subdev: &ethercrab::SubDevice, index: u16, subindex: impl Into<ethercrab::SubIndex>, data: T) -> Self {
        use ethercrab::EtherCrabWireWrite;
        if data.packed_len() > 4 {
            todo!("support for larger writes");
        }

        let subindex = subindex.into();

        println!("writing data to {:02x} s {:?}: {:02x?}", index, subindex, data);

        let mut buf = [0u8; 4];
        data.pack_to_slice(&mut buf).unwrap();

        let req = ethercrab::coe::services::download(subdev.mailbox_counter(), index, subindex, buf, data.packed_len() as u8);
        let inner = MbxWriteRead::new(req);

        Self {
            inner,
            ty: core::marker::PhantomData,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) {
        self.inner.start(maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx)
    }

    fn update<'p>(&mut self, received: ReceivedPdu<'p>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, identifier: Option<u8>, idx: u16) -> Option<(ethercrab::coe::services::SdoExpeditedDownload, ReceivedPdu<'p>)> {
        if let Some((header, bytes)) = self.inner.update(received, header, maindevice, retry_count, timeout, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx) {
            println!("\nsdo write header: {header:?}");
            return Some((header, bytes));
        }
        None
    }
}

enum ConfigureFmmus {
    SyncManagers(CategoryIter<{ethercrab::SyncManager::PACKED_LEN}>, heapless::Vec<ethercrab::SyncManager, 8>),
    FmmuMappings(heapless::Vec<ethercrab::SyncManager, 8>, CategoryIter<{ethercrab::FmmuUsage::PACKED_LEN}>, heapless::Vec<ethercrab::FmmuUsage, 16>),
    ConfigureFmmus{
        input_iter: heapless::index_map::IntoIter<u8, FmmuMapping, 16>,
        output_iter: heapless::index_map::IntoIter<u8, FmmuMapping, 16>,
        current_input: Option<ConfigureFmmu>,
        current_output: Option<ConfigureFmmu>,
    },
}

impl ConfigureFmmus {
    fn new() -> Self {
        Self::SyncManagers(CategoryIter::new(ethercrab::CategoryType::SyncManager, 0), Default::default())
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) {
        match self {
            Self::SyncManagers(s, _) => {
                s.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);
            }
            _ => unreachable!(),
        }
    }

    fn update<const I: usize, const O: usize>(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16, subdev: &mut ethercrab::SubDevice, identifier: Option<u8>, config: &PdoConfig<'_, I, O>, pdi_offset: &mut ethercrab::PdiOffset) -> bool {
        match self {
            Self::SyncManagers(managers, collected) => {
                if let Some(more) = managers.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx) {
                    if let Some(buf) = managers.buffer() {
                        use ethercrab::EtherCrabWireRead;
                        let mgr = ethercrab::SyncManager::unpack_from_slice(&buf).unwrap();

                        collected.push(mgr);
                    } else {
                        panic!("could not find sync manager")
                    }

                    if !more {
                        println!("managers: {collected:?} (len: {})", collected.len());

                        let mut fmmus = CategoryIter::new(ethercrab::CategoryType::Fmmu, 0);
                        fmmus.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);

                        *self = Self::FmmuMappings(core::mem::take(collected), fmmus, Default::default());
                    }
                }
            }
            Self::FmmuMappings(managers, fmmus, collected) => {
                if let Some(more) = fmmus.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx) {
                    if let Some(buf) = fmmus.buffer() {
                        use ethercrab::EtherCrabWireRead;
                        let fmmu = ethercrab::FmmuUsage::unpack_from_slice(&buf).unwrap();

                        println!("{fmmu:?}");

                        collected.push(fmmu);
                    } else {
                        panic!("could not find sync manager")
                    }

                    if !more {
                        println!("sms: {:?},\n fmmus: {:?}", managers, collected);
                        let inputs = FmmuMapping::from_config(config, ethercrab::PdoDirection::MasterRead, &managers, &collected);
                        let outputs = FmmuMapping::from_config(config, ethercrab::PdoDirection::MasterWrite, &managers, &collected);

                        println!("inputs (len {}): {inputs:?}, outputs (len {}): {outputs:?}", inputs.len(), outputs.len());

                        let mut input_iter = inputs.into_iter();
                        let mut output_iter = outputs.into_iter();

                        let current_input = input_iter.next().map(|(sm_idx, mapping)| {
                            ConfigureFmmu::start_new(sm_idx, mapping, ethercrab::SyncManagerType::ProcessDataRead, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, Some(1), idx)
                        });

                        /*
                        let current_output = output_iter.next().map(|(sm_idx, mapping)| {
                            ConfigureFmmu::start_new(sm_idx, mapping, ethercrab::SyncManagerType::ProcessDataWrite, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, Some(2), idx, &pdi_offset)
                        });
                        */

                        *self = Self::ConfigureFmmus{
                            input_iter,
                            output_iter,
                            current_input,
                            current_output: None,
                        };
                    }
                }
            }
            Self::ConfigureFmmus {
                input_iter,
                output_iter,
                current_input,
                current_output,
            } => {
                println!("id: {:?}", identifier);
                match identifier.map(|id| (id >> 2) & 0b11) {
                    Some(1) => {
                        let input = current_input.as_mut().unwrap();

                        if input.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, identifier, idx, pdi_offset, subdev, ethercrab::PdoDirection::MasterRead) {
                            *current_input = input_iter.next().map(|(sm_idx, mapping)| {
                                ConfigureFmmu::start_new(sm_idx, mapping, ethercrab::SyncManagerType::ProcessDataRead, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, Some(1), idx, )
                            });

                            // doing this sequentially again
                            // due to needing sequential access to the pdi
                            if current_input.is_none() {
                                *current_output = output_iter.next().map(|(sm_idx, mapping)| {
                                    ConfigureFmmu::start_new(sm_idx, mapping, ethercrab::SyncManagerType::ProcessDataWrite, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, Some(2), idx)
                                });
                            }

                            if current_input.is_none() && current_output.is_none() {
                                return true;
                            }
                        }
                    }
                    Some(2) => {
                        let output = current_output.as_mut().unwrap();

                        if output.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, identifier, idx, pdi_offset, subdev, ethercrab::PdoDirection::MasterWrite) {
                            *current_output = output_iter.next().map(|(sm_idx, mapping)| {
                                ConfigureFmmu::start_new(sm_idx, mapping, ethercrab::SyncManagerType::ProcessDataWrite, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, Some(2), idx)
                            });

                            if current_input.is_none() && current_output.is_none() {
                                return true;
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }
        false
    }
}

#[derive(Debug)]
struct FmmuMapping {
    sync_manager: ethercrab::SyncManager,
    fmmu_index: u8,
    length: u16,
}

impl FmmuMapping {
    fn from_config<const I: usize, const O: usize, const N: usize>(config: &PdoConfig<'_, I, O>, direction: ethercrab::PdoDirection, sync_managers: &[ethercrab::SyncManager], fmmus: &[ethercrab::FmmuUsage]) -> heapless::index_map::FnvIndexMap<u8, Self, N> {
        use ethercrab::{PdoDirection, SyncManagerType};
        let objects = match direction {
            PdoDirection::MasterRead => config.inputs.as_slice(),
            PdoDirection::MasterWrite => config.outputs.as_slice(),
        };

        let ty = match direction {
            PdoDirection::MasterRead => SyncManagerType::ProcessDataRead,
            PdoDirection::MasterWrite => SyncManagerType::ProcessDataWrite,
        };

        // need to use this and iterate over Fmmu category instead of FmmuExt
        let fmmu_usage = match direction {
            PdoDirection::MasterRead => ethercrab::FmmuUsage::Inputs,
            PdoDirection::MasterWrite => ethercrab::FmmuUsage::Outputs,
        };

        use heapless::index_map::{IndexMap, FnvIndexMap, Entry};
        let mut config: IndexMap::<u8, Self, _, N> = FnvIndexMap::new();

        for (i, assignment) in objects.iter().enumerate() {
            let (sync_manager_idx, sync_manager) = sync_managers.iter().enumerate().find(|(_, sm)| sm.usage_type() == ty).map(|(idx, sm)| (idx as u8, sm)).unwrap();

            let fmmu_index = fmmus.iter().position(|&usage| usage == fmmu_usage).map(|pos| pos as u8).unwrap();

            let mut len = assignment.len_bytes();

            match config.entry(sync_manager_idx) {
                Entry::Occupied(mut cfg) => {
                    cfg.get_mut().length += len;
                }
                Entry::Vacant(entry) => {
                    let mut sync_manager = *sync_manager;
                    //sync_manager.length = len;
                    entry.insert(Self {
                        sync_manager,
                        fmmu_index,
                        length: len,
                    });
                }
            }
        }
        config
    }
}

struct ConfigureFmmu {
    receive_sync_manager: bool,
    receive_fmmu: bool,
    fmmu: FmmuConfig,
}

impl ConfigureFmmu {
    fn from_fmmu(fmmu: FmmuConfig) -> Self {
        Self {
            receive_sync_manager: false,
            receive_fmmu: false,
            fmmu,
        }
    }

    /// both creates and starts self
    /// - this is because the fmmu instantiation depends on the config given from writing to the sync manager
    fn start_new(sm_idx: u8, mapping: FmmuMapping, sm_type: ethercrab::SyncManagerType, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, identifier: Option<u8>, idx: u16) -> Self {

        println!("sm config: {configured_addr} {sm_idx} {:?} {}, fmmu: {}", mapping.sync_manager, mapping.length, mapping.fmmu_index);

        let ((frame, handle), config) = maindevice.prep_write_sm_config(configured_addr, sm_idx, &mapping.sync_manager, mapping.length).unwrap().unwrap();
        setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), Some(1 | (identifier.unwrap_or(0) << 2)));


        println!("starting fmmu\n");
        let mut fmmu = FmmuConfig::new(mapping.fmmu_index, sm_type, &config);
        fmmu.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, Some(2 | (identifier.unwrap_or(0) << 2)), idx);

        Self::from_fmmu(fmmu)
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, identifier: Option<u8>, idx: u16, pdi_offset: &mut ethercrab::PdiOffset, subdev: &mut SubDevice, direction: ethercrab::PdoDirection) -> bool {
        // first 2 bits to identify
        match identifier.map(|id| id & 0b11) {
            Some(1) => {
                self.receive_sync_manager = true;
                if self.receive_fmmu {
                    return true;
                }
            }
            Some(2) => {
                if let Some(segment) = self.fmmu.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, identifier, idx, pdi_offset) {
                    use ethercrab::PdoDirection;
                    match direction {
                        PdoDirection::MasterRead => subdev.config.io.input = segment,
                        PdoDirection::MasterWrite => subdev.config.io.output = segment,
                    }

                    self.receive_fmmu = true;
                    if self.receive_sync_manager {
                        return true;
                    }
                }
            }
            _ => unreachable!(),
        }
        false
    }
}

enum FmmuConfig {
    ReadFmmu {
        fmmu_idx: u8,
        sm_type: ethercrab::SyncManagerType,
        sm_length_bytes: u16,
        sm_physical_start_addr: u16,
    },
    WriteConfig(ethercrab::Fmmu, u16, u8),
    CheckFmmu(ethercrab::PdiSegment),
}

impl FmmuConfig {
    fn new(fmmu_idx: u8, desired_type: ethercrab::SyncManagerType, config: &ethercrab::sync_manager_channel::SyncManagerChannel) -> Self {
        Self::ReadFmmu {
            fmmu_idx,
            sm_type: desired_type,
            sm_length_bytes: config.length_bytes,
            sm_physical_start_addr: config.physical_start_address,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, identifier: Option<u8>, idx: u16) {
        match self {
            Self::ReadFmmu {
                fmmu_idx,
                sm_type,
                sm_length_bytes,
                sm_physical_start_addr,
            } => {
                let (frame, handle) = maindevice.prep_read_fmmu(configured_addr, *fmmu_idx).unwrap().unwrap();

                setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), identifier);
            }
            _ => unreachable!(),
        }
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, identifier: Option<u8>, idx: u16, pdi_offset: &mut ethercrab::PdiOffset) -> Option<ethercrab::PdiSegment> {
        match self {
            Self::ReadFmmu {
                fmmu_idx,
                sm_type,
                sm_length_bytes,
                sm_physical_start_addr,
            } => {
                use ethercrab::EtherCrabWireRead;
                let mut fmmu = ethercrab::Fmmu::unpack_from_slice(&*received).unwrap();

                let fmmu = if fmmu.enable {
                    fmmu.length_bytes += *sm_length_bytes;
                    fmmu
                } else {
                    ethercrab::Fmmu {
                        logical_start_address: pdi_offset.start_address,
                        length_bytes: *sm_length_bytes,
                        logical_start_bit: 0,
                        logical_end_bit: 7,
                        physical_start_address: *sm_physical_start_addr,
                        physical_start_bit: 0x0,
                        read_enable: matches!(sm_type, ethercrab::SyncManagerType::ProcessDataRead),
                        write_enable: matches!(sm_type, ethercrab::SyncManagerType::ProcessDataWrite),
                        enable: true,
                    }
                };

                println!("fmmu: {fmmu:?}");

                println!("Setting up writing fmmu\n");
                let (frame, handle) = maindevice.prep_write_fmmu(configured_addr, *fmmu_idx, fmmu).unwrap().unwrap();

                setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), identifier);
                *self = Self::WriteConfig(fmmu, *sm_length_bytes, *fmmu_idx);
            }
            Self::WriteConfig(fmmu, len, fmmu_idx) => {
                let starting_pdi = *pdi_offset;
                *pdi_offset = pdi_offset.increment(*len);

                let segment = ethercrab::PdiSegment { bytes: starting_pdi.up_to(*pdi_offset) };

                let (frame, handle) = maindevice.prep_read_fmmu(configured_addr, *fmmu_idx).unwrap().unwrap();

                setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), identifier);

                *self = Self::CheckFmmu(segment);
            }
            Self::CheckFmmu(segment) => {
                use ethercrab::EtherCrabWireRead;
                let mut fmmu = ethercrab::Fmmu::unpack_from_slice(&*received).unwrap();

                println!("\n\nfmmu check: {fmmu:?}\n");
                return Some(segment.clone());
            }
        }
        None
    }
}

enum PreOpConfigState<'a> {
    Pdos(PdoMappingConfig<'a>),
    Fmmus(ConfigureFmmus),
    SafeOpTransition(Transition),
}

impl <'a> PreOpConfigState<'a> {
    fn new<const I: usize, const O: usize>(config: &'a PdoConfig<'a, I, O>, subdev: &ethercrab::SubDevice) -> Self {
        Self::Pdos(PdoMappingConfig::new(config, subdev))
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox, configured_addr: u16, idx: u16) {
        match self {
            Self::Pdos(pdos) => pdos.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, None, idx),
            _ => unreachable!(),
        }
    }

    fn update<const I: usize, const O: usize>(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, write_mbx: &ethercrab::Mailbox, read_mbx: &ethercrab::Mailbox,  configured_addr: u16, idx: u16, subdev: &mut ethercrab::SubDevice, identifier: Option<u8>, config: &'a PdoConfig<'a, I, O>, pdi_offset: &mut ethercrab::PdiOffset) -> bool {
        match self {
            Self::Pdos(pdos) => {
                if pdos.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, write_mbx, read_mbx, configured_addr, identifier, idx, subdev, config) {
                    let mut fmmus = ConfigureFmmus::new();
                    fmmus.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);
                    
                    println!("\n\ngoing to fmmus\n\n");

                    *self = Self::Fmmus(fmmus);
                }
            }
            Self::Fmmus(fmmus) => {
                if fmmus.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx, subdev, identifier, config, pdi_offset) {

                    println!("io state: {:?}", subdev.config.io);
                    //panic!("io state: {:?}", subdev.config.io);

                    let mut state = Transition::new(ethercrab::SubDeviceState::SafeOp);
                    state.start(maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx);
                    *self = Self::SafeOpTransition(state);
                }
            }
            Self::SafeOpTransition(transition) => {
                if transition.update(received, header, maindevice, retry_count, timeout_duration, tx_entries, sock, ring, configured_addr, idx) {
                    return true
                }
            }
        }
        false
    }
}

struct Transition {
    requested: ethercrab::SubDeviceState,
    state: TransitionState,
}

impl Transition {
    fn new(requested: ethercrab::SubDeviceState) -> Self {
        Self {
            requested,
            state: TransitionState::Transition,
        }
    }

    fn start(&mut self, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) {
        let (frame, handle) = maindevice.prep_request_subdevice_state(configured_addr, self.requested).unwrap().unwrap();

        setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), None);
    }

    fn update(&mut self, received: ReceivedPdu<'_>, header: PduHeader, maindevice: &MainDevice, retry_count: usize, timeout_duration: &Timespec, tx_entries: &mut BTreeMap<u64, TxBuf>, sock: &RawSocketDesc, ring: &mut io_uring::IoUring, configured_addr: u16, idx: u16) -> bool {
        match &mut self.state {
            TransitionState::Transition => {
                use ethercrab::EtherCrabWireRead;
                let res = ethercrab::AlControl::unpack_from_slice(&*received).unwrap();

                if res.error {
                    todo!("error transitioning to {:?}", self.requested);
                }

                let (frame, handle) = maindevice.prep_wait_subdevice_state(configured_addr, self.requested).unwrap().unwrap();
                setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), None);
                println!("\nwaiting for {:?} to finish\n", self.requested);
                self.state = TransitionState::WaitForAck;
            }
            TransitionState::WaitForAck => {
                use ethercrab::EtherCrabWireRead;
                let res = ethercrab::AlControl::unpack_from_slice(&*received).unwrap();

                if res.state != self.requested {

                    println!("requested {:?} but still in state {:?}", self.requested, res.state);

                    let (frame, handle) = maindevice.prep_wait_subdevice_state(configured_addr, self.requested).unwrap().unwrap();

                    setup_write(frame, handle, retry_count, timeout_duration, tx_entries, sock, ring, Some(idx), None);
                    return false;
                }
                return true;
            }
        }
        false
    }
}

enum TransitionState {
    Transition,
    WaitForAck,
}
